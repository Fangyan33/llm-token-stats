# 小时、日、月用量物化视图

请求按**北京时间的开始日期**归入日汇总。例如，请求在 23:59 开始、次日 00:01 结束，仍计入开始当天。当天按小时汇总，次日生成日汇总（T+1）。当月汇总累计到昨天。

`usage-worker` 是独立的 Go 程序，每小时刷新一次 Doris 4.1.3 异步物化视图。每天北京时间 01:00 还会先更新日视图，再从日视图计算月汇总。统计 HTTP API 尚未实现。刷新顺序和恢复逻辑见[实现计划](plan/daily-monthly-summary-design.md)。

项目固定使用 `Asia/Shanghai`，不依赖主机或查询客户端的默认时区。Unix 毫秒时间戳保持标准数值，不加 8 小时；Consumer 在写入前生成北京时间的 `request_date`，SQL 会话和 Stream Load 同步使用该时区，`DATETIME(3)` 审计时间也按北京时间写入。无需在查询时逐行转换日期。

```sql
SET time_zone = 'Asia/Shanghai';
-- 北京时间 2026-11-22 全天，一条观察请求一行，冲突请求保留诊断标记。
SELECT * FROM metering.requests WHERE request_date = '2026-11-22';
-- 已结束且刷新成功的小时。
SELECT * FROM metering.usage_hourly WHERE request_date = '2026-11-22';
-- 已由 Worker 刷新的北京时间日汇总；未知值保持 NULL。
SELECT * FROM metering.usage_daily_mv WHERE request_date = '2026-11-22';
-- 北京时间自然月；当前月累计到昨日。
SELECT * FROM metering.usage_monthly_mv WHERE request_month = '2026-11-01';
```

## 数据流与维度

小时和日用量分别从 `usage_effective` 聚合。日任务完成后，将小时用量按天合计与日用量核对，月用量从日用量生成。独立的请求小时统计按无冲突观察计数，包含没有有效用量的错误请求，查询和回填见[调度与恢复](../doris-summary-coordination.md#查询小时请求与错误数)。

```mermaid
flowchart LR
  events_raw --> request_statistics --> request_hourly_mv --> request_hourly
  request_conflict_ids --> request_statistics
  summary_mv_refresh_state --> request_hourly
  events_raw --> usage_effective
  request_conflict_ids --> usage_effective
  usage_effective --> usage_hourly_mv --> usage_hourly
  summary_mv_refresh_state --> usage_hourly
  usage_effective --> usage_daily_mv
  usage_daily_mv --> usage_monthly_mv
  summary_dirty_notifications --> usage-worker
  usage-worker --> request_hourly_mv
  usage-worker --> usage_hourly_mv
  usage-worker --> usage_daily_mv
  usage-worker --> usage_monthly_mv
```

用量统计中，每条输入和输出 token 均有值的响应贡献一条记录，按持久冲突标记排除冲突。请求开始事件不计入用量，但参与请求小时统计。

三种用量物化视图保留 cluster_name、deployment_environment、customer_id、api_key_id、service_id、provider_id、model、usage_source、user_id、service_name、provider_name、customer_name 十二个维度。

请求小时视图沿用上述维度中的归属 ID、名称、集群、环境和模型。模型优先取响应模型，缺失时取请求模型。请求按 `http_status`、`business_outcome` 和 `response_streaming` 区分，不按 `usage_source` 分组。

服务、供应商、API Key 等报表从相同基础粒度再次 GROUP BY，不混存重复的总计行。

未知客户、服务或供应商保留 NULL。客户/API Key 报表要求对应 ID 已知；服务/供应商报表按已知服务/供应商 ID 查询，包含客户未知但归属服务已知的请求。

服务、供应商和客户均按 ID 与名称共同分组。同名不同 ID 或同 ID 不同名称分别统计。ID 为 NULL 时仍按名称区分。

全未知名称保持 NULL，Worker 的月/日对账同时校验名称与指标。

## 用量资格和指标

日视图按北京时间请求日期 `request_date` 分组；月视图以自然月首日 `request_month` 分组。模型取 `response_model`，缺失归入 NULL 组。来源取响应的输入 token 来源：按事件契约，输入和输出均有值时均为 reported。

- `usage_record_count` 统计有效响应明细行数。月视图累加日记录数。同一组只有开始事件或用量缺失时，不产生汇总行。
- 观察不完整或缺少结束标记时，输入和输出均已报告的响应仍然计入。HTTP 状态和采集端的 `usage_eligible` 不参与筛选。
- 输入、输出及其合计采用 DECIMAL(38,0)。`total_tokens` 等于输入加输出。
- 缓存读、缓存写、推理和服务端报告总量独立求和，每项保留已知记录数。全组未上报的子项为 NULL，明确报告的零保留为 0。

## 时间范围和生命周期

原始、小时、日、月统计统一保留“前 12 个完整自然月＋当月”。例如 2026-10-28 保留起点为 2025-10-01，日、月统计截止 2026-10-27。所有边界按北京时间，查询范围左闭右开。

明细继续按日分区，Doris 自动预建当天及未来两日；不再按固定 365 天自动删除。Worker 按月首边界清理过期分区。Doris 禁止在启用动态分区时手动删除，因此任务在清理单表期间暂停动态分区，退出时恢复自动创建；异常或崩溃后的下一轮也恢复该设置。冲突标记、通知及消费恢复凭据不随明细过期一起删除。

扩大保留范围不能恢复已删除数据。collection_start_date 必须是实际采集开始日期，不能由最早非空行或空分区推断。实际范围内缺失的源分区记为 GAP；不能创建空历史分区并报告零值。首个采集月份可以只有部分覆盖，并明确展示 coverage_start/coverage_end。

## 刷新和恢复

小时物化视图按 `request_date` 分区，按北京时间整点 `request_hour` 分组。每小时重算当天分区，午夜重算昨天。查询视图按 HOUR 成功状态和覆盖截止整点过滤。日版本变化或小时覆盖缺失时重算历史小时，按维度累加全部指标，与日汇总双向对账。小时任务不确认日期通知。

日、月汇总只计算已结束的北京时间日期。正常运行优先处理昨日所在月份，并补齐历史通知和停机遗漏；回填按月顺序执行。当日和未来日期可以存在空分区元数据。

日刷新校验 Doris 任务和指标后，仅确认它捕获的通知。月刷新等待该月应有的日覆盖完整，并按日结果对账；日成功后中断或月失败时，下轮可以继续。日/月分区之间没有原子发布保证。

[协调与任务恢复](../doris-summary-coordination.md)给出运行入口、状态、并发和故障边界。[数据库对象与字段](../doris-database-schema.md)提供字段字典。初始化仅创建当前统计对象；不再创建旧日/月汇总实体表或旧临时分区发布状态表。

## 验证边界

隔离 Doris 和 Kubernetes 分别验证汇总口径、任务恢复及采集链路。生产资源、执行预算和 G0–G5 验收需在目标环境完成。
