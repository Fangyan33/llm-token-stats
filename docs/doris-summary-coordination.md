# Doris 小时、日、月统计调度与恢复

`usage-worker` 每小时刷新当天的小时用量和请求数，午夜补齐昨天最后一小时。每天北京时间 01:00 先计算已结束日期的用量，再汇总到对应月份（T+1）。Observer 直写和 Kafka 两种模式共用这套调度机制，无需额外部署 PostgreSQL。

Kafka 模式下，Consumer 按以下顺序确认 Doris 中的数据可查，随后提交 offset，无需等待汇总完成。

1. 原始事件或拒收记录。
2. 请求冲突标记。
3. 需要重算的日期通知。
4. 本批次的处理凭据。

## 查询小时用量

查询 `usage_hourly`。例如北京时间 14:00 触发的任务成功后，当天覆盖区间为 [00:00, 14:00)。请求按开始时间归属，迟到的结果随当天分区重算补入。底层 `usage_hourly_mv` 可能包含未结束小时，请勿直接用于报表。

`HOUR` 每天保存一条状态，`coverage_end` 是不包含在内的北京时间整点。查询视图只返回状态为 `SUCCEEDED` 的日期，刷新期间或失败时该日期可能暂时查不到。请结合状态区分空结果和缺口。午夜先刷新昨天，日任务成功后再按日版本重算并核对全部维度和指标。历史通知仅由日任务确认。

## 查询小时请求与错误数

查询 `request_hourly`，按北京时间请求开始小时和 HTTP 状态码汇总 `SUM(request_count)`。可按 `api_key_id`、`customer_id`、`provider_id`、`user_id` 等筛选。示例见[小时错误查询](../scripts/sql/query_request_hourly.sql)。

`REQ_HOUR` 与 `HOUR` 分别记录覆盖范围，均按天刷新，只发布已成功覆盖的整小时。当天和午夜收尾时校验时间窗口、小时边界和正计数。日任务成功后，按日版本补算整天的请求数，与 `request_statistics` 的无冲突观察按小时和全部维度双向核对。日版本用于触发重算，计数直接来自请求明细。校验失败时该日期不可见，后续调度根据失败状态或日版本变化重试。指定日期回填会同时重建请求和用量。

同一天的开始与结果事件按观察 ID 合并。只有开始事件时，状态码为空，仍计入总数。只有结果事件时也计一次。HTTP 429 可能来自网关或上游。流式响应不完整与 HTTP 错误可能重叠，两项不能直接相加。漏采的请求无法从此视图恢复。

## 实时与合并查询

完成 011 的库执行 [012_hourly_realtime.sql](../migrations/doris/upgrades/012_hourly_realtime.sql)。四个普通视图均沿用对应小时视图的列顺序、归属维度和计数口径，查询时计算，无需调整 Worker 调度。见[查询示例](../scripts/sql/query_hourly_realtime.sql)。

| 视图 | 数据范围 |
| --- | --- |
| `usage_hourly_realtime` | 当天从 HOUR 覆盖终点开始的有效用量 |
| `request_hourly_realtime` | 当天从 REQ_HOUR 覆盖终点开始的无冲突请求 |
| `usage_hourly_all` | `usage_hourly` 全部已发布小时与当天实时用量 |
| `request_hourly_all` | `request_hourly` 全部已发布小时与当天实时请求 |

实时部分取北京时间当天已入库的明细。各自的 `coverage_end` 整点归入实时部分。当天没有成功状态时，包括刷新中和失败时，对应的已发布视图隐藏当天，实时视图改查当天全部明细。历史日期只取已发布的小时，午夜后昨日尚未发布的数据需等 Worker 补齐。

例如 14:35 时若覆盖到 14:00，实时视图只取 14:00 起的记录。13:59 开始、14:05 才上报用量的请求归属 13 点，等后续分区重算后补入。查询当天累计时对 `_all` 按北京时间筛选 `request_date`，无需再叠加 `_realtime`。请求数和有效用量记录数分别取 `SUM(request_count)` 和 `SUM(usage_record_count)`。

## 状态与责任

| 对象 | 写入者及作用 |
| --- | --- |
| summary_dirty_notifications | Doris 直写和 Kafka 消费链路都记录日期变更。INGEST、CONFLICT 通知幂等 |
| consumer_batch_receipts / consumer_partition_* | Consumer 的处理凭据、起点和缺口；不等于汇总版本 |
| summary_mv_refresh_runs | Worker 的刷新 UUID、目标分区、任务 ID、输入摘要和恢复状态 |
| summary_mv_refresh_inputs | Worker 捕获的精确日期通知集合，仅关联 SUCCEEDED 日任务的输入才被确认 |
| summary_mv_refresh_state | 每期最近成功版本、覆盖、活动任务和月份依赖的日版本集合 |

排查刷新任务时，先看 `summary_mv_refresh_runs` 和 `summary_mv_refresh_state` 的 `record_json`。

| 状态 | 含义 |
| --- | --- |
| `PENDING`、`RUNNING`、`UNCERTAIN` | 任务待执行、正在执行或结果未确定，均不能确认成功 |
| `SUCCEEDED` | 任务和指标均已核验通过 |
| `FAILED` | 已确认任务失败 |
| `GAP` | 缺少源分区，或月汇总所需的日结果不全 |
| `EXPIRED` | 统计期已超出按自然月计算的保留窗口 |

`coverage_start` 和 `coverage_end` 只表示已计算的时间范围。排查 Kafka 数据缺失或积压时，还需检查 `consumer_partition_gaps` 和消费延迟（lag）。

启动新任务时会保留上次成功的 ID 和时间。刷新期间，物化视图中的数据可能已变化，不能把当前查询结果当作上次成功的快照。

日任务将输入集合、个数和摘要持久化后才提交 SQL。捕获中断时放弃未提交任务，通知继续待处理。刷新完成后先保存成功覆盖，再将 run 置为 SUCCEEDED；中断由下轮根据 Doris 任务恢复。月任务比较完整日版本集合，不依赖一条可能丢失的“月 dirty 更新”。

## 从 CronJob 手动执行

已部署 `llm-token-stats-usage-worker` CronJob 时，可以手动创建 Job 执行一轮汇总。以下以 `metering` 命名空间为例，`$CONTEXT` 为目标集群上下文。

```sh
kubectl --context "$CONTEXT" -n metering create job \
  --from=cronjob/llm-token-stats-usage-worker \
  "llm-token-stats-usage-worker-manual-$(date -u +%Y%m%d%H%M%S)"
```

CronJob 每小时整点以 `--once --scheduled` 启动。北京时间 01:00 起，若当天缺少 `SCHEDULE` 成功标记，就执行每日任务。若长任务触发 Forbid 跳过下一轮，下一次运行会重算当天已结束的所有小时。手动从 CronJob 创建的 Job 也遵循此规则。完整部署步骤见[离线包部署手册](offline-deployment.md)。

## 本地运行

usage-worker 从同一份 `DORIS_DSN` 读取连接和读写超时。`timeout`、`readTimeout`、`writeTimeout` 的缺省值分别为 5 秒、30 秒、30 秒；显式值优先，显式 `0s` 关闭对应超时。北京时间会话设置及参数插值由 Worker 统一设置。

```sh
make build
# DORIS_DSN 由环境或 Secret 提供；不得写入仓库。
dist/usage-worker --config configs/usage-worker.local.json --once
# 区间左闭右开，结束日期不得超过北京时间今日。
dist/usage-worker --config configs/usage-worker.local.json --once \
  --backfill-from 2026-10-01 --backfill-to 2026-10-28
```

单独使用 `--once` 会立即运行小时、日和月任务。指定日期回填时只刷新区间内的小时和日分区，并联动对应月份。首次升级在每日任务中补齐历史小时汇总，优先计算当天和昨天。

先将 collection_start_date 设为该库实际采集开始日期；本地示例值不代表所有库的采集起点。默认刷新等待 1800 秒、任务轮询 2 秒、整轮预算 21600 秒。首次回填及停机恢复自动处理尚未成功的已结束日期；缺口不能当作零。

`collection_start_date` 和回填参数均使用北京时间日期。

## 并发与接管

所有 Kubernetes 任务共用一个预建的 Lease。持有者标识由 Pod 名、Pod UID 和进程 UUID 组成。任务每 20 秒续约一次。续约失败时立即停止发起新操作，超过 45 秒未收到续约确认时也会停止。

**Lease 过期不会阻止旧进程继续向 Doris 提交 SQL。** 接管前必须确认以下两点，无法确认时退出并告警。

1. 旧 Pod 已终止或消失。
2. Doris 没有正在执行的刷新任务或针对该库的 SQL。单 FE 环境检查 `PROCESSLIST`。多 FE 环境若无法确认全部 SQL 已结束，应停止自动接管，人工核验后再清理旧 Lease。

本地模式使用所有入口共用的文件锁，只适合单机/隔离库，不能与 K8s 同库混用。Forbid 仅约束同一 CronJob，不能独立代替 Lease。

## 不确定结果和失败

Worker 提交前记录既有任务 ID 基线，只匹配新出现且目标完全相同的手动任务。提交响应丢失时先查询 tasks('type'='mv')，不能根据全局最近一次成功或 SQL 返回确认通知。任务 ID 一旦确定，后续只检查它。任务完成集合必须与目标分区一致。

任务历史缺失时，确认没有其他在途任务后将该日期留待下一轮强制重算，不伪造成功。超时/进程中断保留恢复信息，下一轮先恢复任务再清理或计算其他日期。零行结果同样记录覆盖，防止旧分组残留。明确失败、覆盖缺口和未知提交状态分别保留诊断。

执行期间 Consumer 可继续入库。新通知下一轮修正，最后成功刷新时间不代表 Kafka 已消费到最新；数据是已观察到的用量统计，不是完整网关调用基数。不得使用 MAX(offset) 宣称连续消费水位。

### 刷新任务查不到时

按同一个 `refresh_id` 关联日志。默认首次立即查询，此后每 2 秒轮询，连续 5 次查不到目标任务且视图没有活动任务时，Worker 记录 `refresh_task_missing_retry_next_run`，保留待处理输入，下一轮重试。若先出现 `summary_refresh_submit_uncertain`，优先排查 REFRESH 命令。Doris 4.1.3 的权限拒绝和分区不存在都可能返回 1105/HY000。

- `refresh_create_priv_denied` 表示 Doris 明确拒绝 CREATE 权限。使用 Worker 身份执行 `SHOW GRANTS`，核对出错视图。确认缺失后由管理员按需授予该视图的 CREATE_PRIV。已有日、月视图的单独授权不覆盖新视图。
- `refresh_partition_missing` 表示 Doris 明确报告目标分区不存在。对照日志中的视图和分区，检查物化视图和源表的分区范围，保留缺口状态，不手动补空分区。
- 若仍报任务缺失，查看 `reason`。当值为 `submit_uncertain` 时检查提交异常，`task_not_registered` 表示尚未观察到新任务，`task_history_missing` 表示之前已知的任务 ID 查不到。结合可见任务数与提交前基线核对，避免仅凭该错误认定刷新失败。

以下为小时视图示例。检查时替换实际库名，授权信息只在本地核对。

```sql
SHOW GRANTS;
SHOW PARTITIONS FROM metering.events_raw;
SHOW PARTITIONS FROM metering.usage_hourly_mv;
SHOW PARTITIONS FROM metering.request_hourly_mv;
SELECT MvName, TaskId, Status, CompletedPartitions
FROM tasks('type'='mv')
WHERE MvDatabaseName='metering' AND MvName IN ('usage_hourly_mv', 'request_hourly_mv');
```

修复后等待下一轮接管原任务，按 `refresh_id` 确认状态变为 `SUCCEEDED`。无需清空刷新状态或重建物化视图。

### 重建日、月物化视图后的旧任务

`009_usage_summary_names.sql` 重建日、月视图并清空 `summary_mv_refresh_state`，保留 `summary_mv_refresh_runs` 和通知记录。旧月任务可能引用已消失的 Doris TaskId 和日成功版本。旧版 Worker 会先报 `refresh_task_missing_retry_next_run`，重提后还可能持续报 `summary_input_changed`，在恢复阶段阻塞小时刷新。

新版 Worker 在恢复月任务前检查日版本和实际覆盖区间。若日版本已失效，或覆盖结束日期不晚于当前采集起点，且对应视图没有在途任务，旧任务记为 `FAILED / stale_month_inputs`，日志出现 `summary_stale_month_retired`。同一轮继续正常调度。输入摘要损坏、查询失败或仍有在途任务时保留恢复记录。月首早于采集起点本身不代表任务失效。

检查原任务和采集范围时使用以下只读查询。

```sql
SELECT period_start, refresh_id, status,
       JSON_EXTRACT_STRING(record_json, '$.coverage_start') AS coverage_start,
       JSON_EXTRACT_STRING(record_json, '$.coverage_end') AS coverage_end,
       JSON_EXTRACT_STRING(record_json, '$.error_code') AS error_code
FROM metering.summary_mv_refresh_runs
WHERE period_type = 'MONTH'
ORDER BY updated_at DESC LIMIT 10;
```

无需删除旧任务或清空协调表。若只手工重建视图且保留了旧的成功状态，先核对实际数据与状态，再按仍有原始分区的日期显式回填。要恢复采集起点之前的数据，须先将 `collection_start_date` 恢复为真实采集起点。起点设为今天时仅刷新今天已结束的小时，日、月汇总在次日生成。

## 迁移与交付

新库按顺序执行以下四个脚本，直接创建当前结构，无需创建旧汇总表或执行历史补丁。

1. `001_init.sql` 创建原始事件表、冲突和拒收记录表，以及明细与诊断视图。
2. `002_consumer_coordination.sql` 创建日期通知、消费凭据和分区恢复表。
3. `003_usage_summaries.sql` 创建请求统计视图、小时查询视图、小时/日/月物化视图和刷新状态表。日汇总读取 `usage_effective`，月汇总累加每日结果。
4. `004_observer_direct.sql` 创建 Observer 直写所需的拒收记录表和批次凭据表。

已有 009 版本库先执行 `010_usage_hourly.sql`，再执行 `011_request_hourly.sql` 后更新 Worker。已有北京时间库升级视图的顺序见[数据库部署说明](../deploy/doris/README.md)。其他旧开发结构需要选择隔离空库重建；初始化工具不会自动删除数据库或升级旧数据。建库后部署 Observer，Kafka 模式同时部署 Consumer，最后开启汇总任务及历史回填。

从 UTC 切换到北京时间时需要空库。已有 UTC 分区不能通过 `CREATE TABLE IF NOT EXISTS` 转成北京时间。初始化工具会拒绝动态分区时区不为 `Asia/Shanghai` 的旧表，禁止混写两个日期口径。

标准 Unix 毫秒和 Lease RFC3339 时间保持原定义，日志时间戳仍可使用 UTC；数据库审计时间与业务日期固定使用北京时间。

查询示例见[用量统计 SQL](../scripts/sql/query_usage_mv.sql)和[刷新状态 SQL](../scripts/sql/summary_mv_status.sql)。

监控至少检查最近成功覆盖的小时、每日调度标记、最后成功统计日期、最老未完成日期、失败/不确定任务、待更新月份和 GAP；K8s 任务退出非零应告警。
