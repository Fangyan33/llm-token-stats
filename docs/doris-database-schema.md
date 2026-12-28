# Doris 数据库表与字段说明

查单次请求时先看 `requests`，排查事件内容时看 `event_details` 和 `event_conflicts`。核对小时、日、月用量请从 `usage_effective` 入手，再对照 `usage_hourly`、`usage_daily_mv` 和 `usage_monthly_mv`。

本手册列出 12 张实体表（145 个字段）、11 个逻辑视图（348 个字段）和 4 个异步物化视图。实体表的类型和键来自初始化 SQL，视图的字段类型和可空性以 Doris 4.1.3 元数据为准。文档统一了整数显示宽度和 DECIMALV3 的写法。

本地 Consumer 和直写模式下的 Observer 均可写入 `metering_development`。新库与已有库的操作步骤见[初始化与文档再生成](#初始化与文档再生成)。

## 使用口径

- **请求数**按 `observation_id` 去重。一次观察可能同时产生 `request_started` 和 `usage_observed`，按事件行数统计会重复计数。`logical_request_id` 来自客户端，允许缺失或重复。`x_request_id` 是网关看到的 X-Request-Id。
- **用量**以响应为准。`NULL` 表示未知，`0` 表示已知为零。输入总量已包含缓存用量，输出总量已包含推理用量。请求开始时的输入估算仅供诊断，小时、日、月用量汇总使用 `usage_effective`。
- **采集范围**由 Wasm 的 `accepted_request_hosts` 决定。Host 无效或未匹配时不产生事件。Observer 和 Consumer 不再按服务或 Host 筛选，已有诊断记录保持原样。
- **归属**按请求保存，历史数据不回填。服务和客户可分别配置 HTTP/HTTPS 查询。未配置对应 URI 时，服务取本地入口身份（`local`），客户取可信认证结果（`auth`）。已配置查询但无可用结果时，该侧归属字段为 `NULL`。
- **缓存**默认保留成功结果 30 分钟。遇到瞬时故障时最多再用 15 分钟，状态仍为 `mapped`。明确的错误会使旧值失效。观察取消时保留已返回的结果。其余查询到原截止时间再检查旧值，无法复用时记为 `lookup_timeout`。迟到结果不会改写事件。
- **时间**按北京时间划分业务日期。`*_at_ms` 是 Unix 毫秒时间戳，无需加 8 小时。`*_elapsed_us` 从网关收到请求头开始计时，单位为微秒。视图计算的 `ttft_ms` 和 `tpot_ms` 以毫秒为单位。`DATETIME(3)` 记录北京时间的审计时间。
- **消费进度**只能在同一 topic 的同一分区内比较。区间包含 first 和 last，不含 next。Doris 依靠 Unique Key 去重。表间关联由应用维护，未声明外键。协调表不提供数据库锁或 Kafka 与 Doris 之间的分布式事务。
- **汇总**由 `usage-worker` 每小时刷新请求和用量的小时统计，每日刷新日、月用量并修正历史小时统计。它也负责任务恢复和按自然月清理。统计 HTTP API 尚未实现，生产环境仍需单独验收。

## 表与视图总览

| 名称 | 类型 | 作用 | 实现状态 |
| --- | --- | --- | --- |
| [events_raw](#events_raw) | 实体表 | 保存计量事件，供明细查询、重放和冲突排查使用。同一事件有多种内容时保留各版本 | 已实现 |
| [request_conflict_ids](#request_conflict_ids) | 实体表 | 记录发生冲突的请求。即使原始证据过期，这些请求仍从有效用量中排除 | 已实现 |
| [ingest_rejections](#ingest_rejections) | 实体表 | 记录 Kafka 消息被拒收的位置、摘要和原因码，不保存原始消息 | 已实现 |
| [summary_dirty_notifications](#summary_dirty_notifications) | 实体表 | 记录因事件入库、冲突或修复而需要重新汇总的日期 | 已实现 |
| [consumer_batch_receipts](#consumer_batch_receipts) | 实体表 | 记录已处理的消费批次，证明入库结果、冲突标记和日期通知均已可查 | 已实现 |
| [consumer_partition_origins](#consumer_partition_origins) | 实体表 | 记录每个消费分区的可信起点，用于检查消费是否连续以及恢复后是否完整 | 已实现 |
| [consumer_partition_gaps](#consumer_partition_gaps) | 实体表 | 记录无法确认是否已完整消费的 offset 区间 | 已实现 |
| [summary_mv_refresh_runs](#summary_mv_refresh_runs) | 实体表 | 保存物化视图刷新记录，供审计和中断后恢复使用 | 已实现 |
| [summary_mv_refresh_inputs](#summary_mv_refresh_inputs) | 实体表 | 记录每次日刷新读取的通知。任务成功后才将这些通知标为已处理 | 已实现 |
| [summary_mv_refresh_state](#summary_mv_refresh_state) | 实体表 | 记录小时、日和月汇总已覆盖的日期及最近一次成功刷新的状态 | 已实现 |
| [observer_ingest_rejections](#observer_ingest_rejections) | 实体表 | 记录 Observer 直写时未通过校验的事件及原因 | 已实现 |
| [observer_batch_receipts](#observer_batch_receipts) | 实体表 | 记录 Observer 已完成直写的批次，供恢复时核对 | 已实现 |
| [event_conflicts](#event_conflicts) | 逻辑视图 | 列出同一观察中内容有冲突的事件及其摘要 | 已实现 |
| [event_details](#event_details) | 逻辑视图 | 查看各事件的业务字段及响应耗时 | 已实现 |
| [requests](#requests) | 逻辑视图 | 跨日期合并开始和结果事件，按请求排查冲突 | 已实现 |
| [usage_effective](#usage_effective) | 逻辑视图 | 输入与输出 token 均已知的响应用量明细 | 已实现 |
| [request_statistics](#request_statistics) | 逻辑视图 | 按北京时间的请求日期检查用量来源和冲突 | 已实现 |
| [usage_hourly](#usage_hourly) | 逻辑视图 | 仅展示 HOUR 状态成功且早于 coverage_end 的小时。 | 已实现 |
| [request_hourly](#request_hourly) | 逻辑视图 | 仅展示 REQ_HOUR 状态成功且早于 coverage_end 的小时 | 已实现 |
| [usage_hourly_realtime](#usage_hourly_realtime) | 逻辑视图 | 按 HOUR 发布边界聚合 usage_effective 中未汇总的小时 | 已实现 |
| [usage_hourly_all](#usage_hourly_all) | 逻辑视图 | 合并 usage_hourly 和 usage_hourly_realtime，查询当天时按 request_date 筛选 | 已实现 |
| [request_hourly_realtime](#request_hourly_realtime) | 逻辑视图 | 按 REQ_HOUR 发布边界聚合 request_statistics 中未汇总的无冲突请求 | 已实现 |
| [request_hourly_all](#request_hourly_all) | 逻辑视图 | 合并 request_hourly 和 request_hourly_realtime，查询当天时按 request_date 筛选 | 已实现 |
| [usage_daily_mv](#usage_daily_mv) | 异步物化视图 | 按天汇总有效用量，保留归属未知的记录。仅手动刷新已结束的日期 | 已实现，生产验收待完成 |
| [usage_monthly_mv](#usage_monthly_mv) | 异步物化视图 | 按自然月累加已确认的日汇总结果 | 已实现，生产验收待完成 |
| [usage_hourly_mv](#usage_hourly_mv) | 异步物化视图 | 按请求开始小时汇总有效用量。按天刷新，查询已结束小时请使用 usage_hourly | 已实现，生产验收待完成 |
| [request_hourly_mv](#request_hourly_mv) | 异步物化视图 | 按请求开始小时、归属和响应状态统计无冲突请求数 | 已实现，生产验收待完成 |

## 数据流与逻辑关联

```mermaid
flowchart TD
  Observer -- Kafka 投递 --> Kafka
  Kafka --> Consumer
  Observer -- Doris 直写 --> events_raw
  Observer --> observer_ingest_rejections
  Observer --> request_conflict_ids
  Observer --> summary_dirty_notifications
  Observer --> observer_batch_receipts
  Consumer --> events_raw
  Consumer --> ingest_rejections
  Consumer --> request_conflict_ids
  Consumer --> summary_dirty_notifications
  Consumer --> consumer_batch_receipts
  Consumer --> consumer_partition_origins
  Consumer --> consumer_partition_gaps
  events_raw --> event_conflicts
  events_raw --> event_details
  event_conflicts -. 排除同事件冲突 .-> event_details
  events_raw --> requests
  request_conflict_ids --> requests
  event_details --> requests
  events_raw --> usage_effective
  request_conflict_ids --> usage_effective
  events_raw --> request_statistics
  request_conflict_ids --> request_statistics
  request_statistics --> request_hourly_mv
  request_hourly_mv --> request_hourly
  summary_mv_refresh_state --> request_hourly
  usage_effective --> usage_hourly_mv
  usage_hourly_mv --> usage_hourly
  summary_mv_refresh_state --> usage_hourly
  usage_effective --> usage_hourly_realtime
  summary_mv_refresh_state --> usage_hourly_realtime
  request_statistics --> request_hourly_realtime
  summary_mv_refresh_state --> request_hourly_realtime
  usage_hourly --> usage_hourly_all
  usage_hourly_realtime --> usage_hourly_all
  request_hourly --> request_hourly_all
  request_hourly_realtime --> request_hourly_all
  usage_effective --> usage_daily_mv
  usage_daily_mv --> usage_monthly_mv
  summary_dirty_notifications --> summary_mv_refresh_inputs
  summary_mv_refresh_inputs --> summary_mv_refresh_runs
  summary_mv_refresh_runs --> summary_mv_refresh_state
```

两种投递模式都按原始或拒收记录、冲突标记、日期通知、批次凭据的顺序写入，并确认可见。凭据可见后，Consumer 提交 Kafka offset，直写 Observer 回收 SQLite 积压。usage-worker 独立刷新并核验汇总。

## events_raw

**作用：** 保存计量事件，供明细查询、重放和冲突排查使用。同一事件有多种内容时保留各版本。

开始事件与结果事件共用 observation_id。Unique Key 使重复写入相同内容时只保留一份。内容不同的版本通过 payload_hash 区分。两种投递模式均将 ingested_at 写为批次冻结时间。Kafka 模式填写 Kafka 坐标，直写模式填写 Observer 来源卷和本地记录 ID。启用请求正文字段选择后，request_started 中选中的字段保存为 request_body，并随规范事件保存在 event_json。无有效项的事件及添加该列前的历史行的 request_body 为 NULL。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer 或直写 Observer |
| 读取者 | 冲突核验、明细视图、统计投影 |
| 数据粒度 | 一个事件的一种内容版本 |
| 唯一键 | request_date, observation_id, event_id, payload_hash |
| 分区、分桶及保留 | 北京时间请求日期动态分区，保留前 12 个完整月加当月，由 Worker 按月首清理；按观察 ID 分 16 桶 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | 未声明 | 唯一键 | 请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID |
| observation_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| event_id | VARCHAR(42) | 否 | 未声明 | 唯一键 | 事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突 |
| payload_hash | CHAR(64) | 否 | 未声明 | 唯一键 | 规范化事件 JSON 的 SHA-256 摘要。相同事件重复写入时去重，内容不同时保留各版本 |
| schema_version | INT | 否 | 未声明 | — | 事件格式版本，当前为 1。Consumer 遇到未知版本时暂停消费相应分区 |
| event_type | VARCHAR(32) | 否 | 未声明 | — | request_started 表示请求开始，usage_observed 表示观察结果。两者合计一次请求 |
| x_request_id | VARCHAR(128) | 是 | 未声明 | — | 网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重 |
| logical_request_id | VARCHAR(128) | 是 | 未声明 | — | Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重 |
| user_id | VARCHAR(512) | 是 | 未声明 | — | 客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL |
| user_agent | VARCHAR(2048) | 是 | 未声明 | — | 请求到达时的 User-Agent，未知时为 NULL |
| request_headers | MAP<STRING, STRING> | 否 | 未声明 | — | 白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map |
| observation_scope | VARCHAR(32) | 否 | 未声明 | — | 观察范围固定为 gateway_response，只记录网关可见的响应，无法覆盖所有上游重试 |
| producer_id | VARCHAR(128) | 否 | 未声明 | — | 生成事件的 Observer 实例 ID，部署时取 Pod UID |
| gateway_instance_id | VARCHAR(128) | 否 | 未声明 | — | 接收请求的网关实例。格式为命名空间/Pod 名称，旧记录可能使用 Pod UID |
| config_version | VARCHAR(128) | 否 | 未声明 | — | 请求开始时生效的采集配置版本。Observer 和 Consumer 均需登记此版本 |
| adapter_id | VARCHAR(64) | 否 | 未声明 | — | 解析响应所用的协议适配器，当前为 chat_completions_v1 |
| route_name | VARCHAR(128) | 否 | 未声明 | — | Envoy 实际匹配的 HTTP 路由名，读取失败时为 unknown。仅用于诊断，不能据此判断 VirtualService 或归属 |
| request_host | VARCHAR(253) | 是 | 未声明 | — | 入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL |
| cluster_name | VARCHAR(128) | 否 | 未声明 | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | 未声明 | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| mapping_status | VARCHAR(32) | 否 | 未声明 | — | 服务解析状态：local、mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| mapping_version | CHAR(64) | 是 | 未声明 | — | 按来源、集群、环境及服务归属计算的 SHA-256 摘要。未知时为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | 未声明 | — | 客户解析状态：auth、mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| customer_mapping_version | CHAR(64) | 是 | 未声明 | — | 按客户来源、部署环境、密钥摘要和客户 ID 计算的 SHA-256 摘要。未知时为 NULL |
| service_id | VARCHAR(128) | 是 | 未声明 | — | 服务查询或独立网关提供的服务 ID，未知时为 NULL |
| service_name | VARCHAR(512) | 是 | 未声明 | — | 请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录 |
| provider_name | VARCHAR(512) | 是 | 未声明 | — | 请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录 |
| customer_name | VARCHAR(512) | 是 | 未声明 | — | 请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录 |
| api_key_id | VARCHAR(128) | 是 | 未声明 | — | 有效请求密钥的 SHA-256 小写十六进制摘要，缺失或非法为 NULL，历史值可能为客户接口 ID |
| customer_id | VARCHAR(128) | 是 | 未声明 | — | 客户查询或认证返回的客户 ID，未知为 NULL，不影响密钥摘要 |
| provider_id | VARCHAR(128) | 是 | 未声明 | — | 服务查询或独立网关提供的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游 |
| identity_status | VARCHAR(16) | 否 | 未声明 | — | 密钥摘要和客户信息完整时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果 |
| identity_hash | CHAR(64) | 否 | 未声明 | — | 对归属、部署和用户信息等 17 项固定字段做规范化后计算的 SHA-256 摘要。计算时排除原始密钥和诊断路由 |
| request_started_at_ms | BIGINT | 否 | 未声明 | — | 网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期 |
| response_streaming | BOOLEAN | 是 | 未声明 | — | 是否为流式响应，未知时为 NULL |
| first_output_elapsed_us | BIGINT | 是 | 未声明 | — | 从网关收到请求头到首次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL |
| last_output_elapsed_us | BIGINT | 是 | 未声明 | — | 从网关收到请求头到最后一次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL |
| observation_ended_at_ms | BIGINT | 是 | 未声明 | — | Observer 停止观察的 Unix 毫秒时间戳，可能与业务结束时间不同。开始事件中为 NULL |
| request_finished_at_ms | BIGINT | 是 | 未声明 | — | 网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL |
| event_created_at_ms | BIGINT | 否 | 未声明 | — | Observer 创建事件的 Unix 毫秒时间戳，不用于确定请求的统计日期 |
| request_model | VARCHAR(1024) | 是 | 未声明 | — | 从请求正文提取的模型名或 ID，缺失或无效时为 NULL |
| request_body | MAP<STRING, STRING> | 是 | 未声明 | — | Observer 按配置从请求正文提取的字段，仅用于开始事件。键为配置别名，值为按长度限制截取的文本，无有效字段时为 NULL |
| response_model | VARCHAR(1024) | 是 | 未声明 | — | 服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL |
| http_status | SMALLINT | 是 | 未声明 | — | 网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL |
| upstream_attempt_count | INT | 是 | 未声明 | — | 网关确认的上游尝试次数，未知时为 NULL。不能据此推算重试消耗的 token |
| response_flags | STRING | 是 | 未声明 | — | 网关响应标志。无法确认或未列入白名单时为 NULL |
| response_code_details | STRING | 是 | 未声明 | — | 白名单内的网关响应诊断码，未知时为 NULL。此字段不保存错误原文 |
| business_outcome | VARCHAR(32) | 是 | 未声明 | — | 响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL |
| terminal_observed | TINYINT | 否 | 未声明 | — | 收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL |
| observation_status | VARCHAR(16) | 是 | 未声明 | — | 观察完整度可取 complete、partial 或 unknown，与 HTTP 请求是否成功无关。开始事件中为 NULL |
| usage_status | VARCHAR(16) | 否 | 未声明 | — | 响应事件可取 known、partial、unknown 或 conflict。开始事件在开启正文采集时为 partial 或 unknown，关闭时为 not_applicable |
| usage_eligible | TINYINT | 否 | 未声明 | — | 采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则 |
| input_tokens | BIGINT | 是 | 未声明 | — | 输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| input_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输入 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 estimated 或 unknown，关闭时为 NULL |
| output_tokens | BIGINT | 是 | 未声明 | — | 输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| output_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输出 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| cached_read_tokens | BIGINT | 是 | 未声明 | — | 缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_read_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 缓存读取 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| cached_write_tokens | BIGINT | 是 | 未声明 | — | 缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_write_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 缓存写入 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| reasoning_tokens | BIGINT | 是 | 未声明 | — | 推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reasoning_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 推理 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| reported_total_tokens | BIGINT | 是 | 未声明 | — | 服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reported_total_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 服务单独上报的总 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| raw_usage_json | STRING | 否 | 未声明 | — | 规范化的用量 JSON，最多 4096 字节。仅保留白名单内的数值字段，排除正文和密钥 |
| raw_usage_truncated | TINYINT | 否 | 未声明 | — | 用量 JSON 是否因超出长度限制而被截断。1 表示已截断，0 表示未截断 |
| anomaly_codes | ARRAY<VARCHAR(64)> | 否 | 未声明 | — | 按固定列表选取的异常码，已去重并排序，不含错误原文 |
| event_json | STRING | 否 | 未声明 | — | 通过校验的规范化事件 JSON，用于重放和核对冲突。包含按配置提取的请求正文字段 |
| kafka_topic | VARCHAR(249) | 是 | 未声明 | — | 来源 Kafka topic，仅在通过 Kafka 投递时填写 |
| kafka_partition | INT | 是 | 未声明 | — | 来源 Kafka 分区号，仅在通过 Kafka 投递时填写 |
| kafka_offset | BIGINT | 是 | 未声明 | — | 消息在来源分区中的 offset，仅在通过 Kafka 投递时填写 |
| ingested_at | DATETIME(3) | 否 | 未声明 | — | Consumer 或直写的 Observer 确定批次时记录的审计时间（北京时间），不用于确定请求的统计日期 |
| observer_source_id | CHAR(32) | 是 | 未声明 | — | Observer 持久卷的来源 ID |
| observer_record_id | BIGINT | 是 | 未声明 | — | 该持久卷内的 SQLite 记录 ID |

## request_conflict_ids

**作用：** 记录发生冲突的请求。即使原始证据过期，这些请求仍从有效用量中排除。

原始冲突证据过期后仍隔离请求，防止剩余变体重新进入有效统计。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer 或直写 Observer 批次处理及 Consumer 补偿巡检 |
| 读取者 | requests、request_statistics、usage_effective |
| 数据粒度 | 一个存在冲突的观察请求 |
| 唯一键 | observation_id |
| 分区、分桶及保留 | 按观察 ID 分 16 桶；长期保留，当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| observation_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| detected_at | DATETIME(3) | 否 | 未声明 | — | Consumer 发现冲突或消费缺口的时间（北京时间） |

## ingest_rejections

**作用：** 记录 Kafka 消息被拒收的位置、摘要和原因码，不保存原始消息。

对于确定不合法的消息，Consumer 必须先确认诊断记录已写入，才能跳过该消息；未知 schema 会暂停分区，不按普通拒收跳过。原始消息不落库。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer |
| 读取者 | 运维诊断及消费核验 |
| 数据粒度 | 一个 Kafka 坐标和原始内容摘要 |
| 唯一键 | kafka_record_date, kafka_topic, kafka_partition, kafka_offset, payload_hash |
| 分区、分桶及保留 | 按北京时间 Kafka 消息日期动态日分区，按 topic/分区分 8 桶。Worker 按月首清理，保留前 12 个完整月加当月 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| kafka_record_date | DATE | 否 | 未声明 | 唯一键 | 将 Kafka 消息时间戳换算为北京时间后得到的日期，用于划分拒收分区和计算保留期限 |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理记录所属的 Kafka topic |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区号。仅可比较同一 topic、同一分区内的 offset |
| kafka_offset | BIGINT | 否 | 未声明 | 唯一键 | 消息在 Kafka 分区内的位置，0 也是有效的 offset |
| payload_hash | CHAR(64) | 否 | 未声明 | 唯一键 | 对被拒收的 Kafka 消息原始 value 字节计算的 SHA-256 摘要，不保存原文 |
| reason | VARCHAR(64) | 否 | 未声明 | — | 预定义的原因码，不含原始消息、密钥或错误原文 |
| kafka_record_at | DATETIME(3) | 否 | 未声明 | — | 将 Kafka 消息时间戳换算为北京时间后得到的时间，不能用作请求开始时间 |
| ingested_at | DATETIME(3) | 否 | 未声明 | — | Consumer 或直写的 Observer 确定批次时记录的审计时间（北京时间），不用于确定请求的统计日期 |

## summary_dirty_notifications

**作用：** 记录因事件入库、冲突或修复而需要重新汇总的日期。

新增事件、冲突、初始化或修复触发重算。通知不是用量增量，也不是已消费布尔位；Worker 仅确认成功任务捕获的通知集合。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer、直写 Observer、初始化任务 |
| 读取者 | usage-worker |
| 数据粒度 | 某日期的一条幂等重算通知 |
| 唯一键 | stat_date, notification_id |
| 分区、分桶及保留 | 按日期/通知 ID 分 4 桶；独立于原始分区保留，当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| stat_date | DATE | 否 | 未声明 | 唯一键 | 日统计或重算通知对应的请求日期（北京时间） |
| notification_id | CHAR(64) | 否 | 未声明 | 唯一键 | 按版本、日期、原因、来源和证据计算的 SHA-256 摘要，用于去除重复的重算通知 |
| reason | VARCHAR(32) | 否 | 未声明 | — | 触发重算的原因码，取值为 INGEST、CONFLICT、INITIALIZE 或 REPAIR，不保存错误原文 |
| source_id | VARCHAR(512) | 否 | 未声明 | — | 通知来源 ID。INGEST 使用固定批次的 batch_id，其他原因使用各自的稳定标识 |
| evidence_hash | CHAR(64) | 否 | 未声明 | — | 对触发当天重算的事件或冲突证据集合计算的 SHA-256 摘要 |
| kafka_topic | VARCHAR(249) | 是 | 未声明 | — | 事件或处理记录所属的 Kafka topic |
| kafka_partition | INT | 是 | 未声明 | — | Kafka 分区号。仅可比较同一 topic、同一分区内的 offset |
| first_offset | BIGINT | 是 | 未声明 | — | Kafka 分区区间的首个 offset，包含该位置 |
| last_offset | BIGINT | 是 | 未声明 | — | Kafka 分区内本批次的最后一个 offset，包含该位置 |
| created_at | DATETIME(3) | 否 | 未声明 | — | 创建恢复记录或通知的时间（北京时间），不参与生成记录 ID |

## consumer_batch_receipts

**作用：** 记录已处理的消费批次，证明入库结果、冲突标记和日期通知均已可查。

原始/拒收、冲突、日期通知和本凭据全部确认可见后才提交 Kafka offset。凭据可能领先于提交，MAX(next_offset) 不能证明连续覆盖。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | 拥有对应分区的 Consumer |
| 读取者 | Consumer 恢复、水位巡检及汇总覆盖核验 |
| 数据粒度 | 一个 Kafka 批次及其对应的通知集合 |
| 唯一键 | kafka_topic, kafka_partition, first_offset, last_offset, batch_id |
| 分区、分桶及保留 | 按 topic/分区分 4 桶；当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理记录所属的 Kafka topic |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区号。仅可比较同一 topic、同一分区内的 offset |
| first_offset | BIGINT | 否 | 未声明 | 唯一键 | Kafka 分区区间的首个 offset，包含该位置 |
| last_offset | BIGINT | 否 | 未声明 | 唯一键 | Kafka 分区内本批次的最后一个 offset，包含该位置 |
| batch_id | CHAR(64) | 否 | 未声明 | 唯一键 | 对固定的 Kafka 位置范围及按 offset 排序的消息摘要、校验分类计算的 SHA-256 摘要 |
| next_offset | BIGINT | 否 | 未声明 | — | 本批最后一个 offset 加 1。批次凭据可能先于 Kafka 提交，不能据此判断已连续提交到哪里 |
| notification_count | BIGINT | 否 | 未声明 | — | 本批已登记且在 Doris 中可查的日期通知数，可以为 0 |
| notification_digest | CHAR(64) | 否 | 未声明 | — | 将本批已确认的通知按日期和通知 ID 排序后计算的 SHA-256 摘要 |
| confirmed_at | DATETIME(3) | 否 | 未声明 | — | 首次确定批次时记录的北京时间，重试沿用原值。写入确认和 Kafka 提交可能更晚 |

## consumer_partition_origins

**作用：** 记录每个消费分区的可信起点，用于检查消费是否连续以及恢复后是否完整。

新组登记最早可用位置，已有组缺可信起点需显式接管；保留多份不兼容起点并阻塞处理，不做最后写入覆盖。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer 分区初始化或显式接管 |
| 读取者 | Consumer 恢复及连续水位巡检 |
| 数据粒度 | 一个消费组在某个分区的可信起点 |
| 唯一键 | group_id, kafka_topic, kafka_partition, origin_id |
| 分区、分桶及保留 | 按 topic/分区分 4 桶；独立保留，当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| group_id | VARCHAR(128) | 否 | 未声明 | 唯一键 | Kafka 消费组 ID。各组分别记录消费起点和缺口 |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理记录所属的 Kafka topic |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区号。仅可比较同一 topic、同一分区内的 offset |
| origin_id | CHAR(64) | 否 | 未声明 | 唯一键 | 按消费组、topic、分区和可信起点等固定信息计算的 SHA-256 摘要 |
| initial_offset | BIGINT | 否 | 未声明 | — | 该消费组在此分区的可信起始 offset。新组取最早可用位置，已有组需显式接管 |
| created_at | DATETIME(3) | 否 | 未声明 | — | 创建恢复记录或通知的时间（北京时间），不参与生成记录 ID |

## consumer_partition_gaps

**作用：** 记录无法确认是否已完整消费的 offset 区间。

记录例如 Kafka 保留期导致的缺口。默认暂停，显式恢复位置必须符合恢复约定；恢复后仍保留历史缺口证据。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer |
| 读取者 | Consumer 恢复、运维及覆盖核验 |
| 数据粒度 | 一个消费组在某个分区的缺口区间 |
| 唯一键 | group_id, kafka_topic, kafka_partition, gap_id |
| 分区、分桶及保留 | 按 topic/分区分 4 桶；独立保留，当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| group_id | VARCHAR(128) | 否 | 未声明 | 唯一键 | Kafka 消费组 ID。各组分别记录消费起点和缺口 |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理记录所属的 Kafka topic |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区号。仅可比较同一 topic、同一分区内的 offset |
| gap_id | CHAR(64) | 否 | 未声明 | 唯一键 | 按消费组、分区和缺口信息计算的 SHA-256 摘要，避免重复记录同一缺口 |
| first_offset | BIGINT | 否 | 未声明 | — | Kafka 分区区间的首个 offset，包含该位置 |
| next_offset | BIGINT | 否 | 未声明 | — | 缺口结束后的第一个 offset。缺口包含 first_offset，不包含此位置 |
| reason | VARCHAR(64) | 否 | 未声明 | — | 消费缺口的原因码。恢复消费后仍保留缺口记录，历史区间仍需核验 |
| detected_at | DATETIME(3) | 否 | 未声明 | — | Consumer 发现冲突或消费缺口的时间（北京时间） |

## summary_mv_refresh_runs

**作用：** 保存物化视图刷新记录，供审计和中断后恢复使用。

提交前持久化恢复信息，成功须匹配 Doris 任务 ID 及完成分区。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | usage-worker |
| 读取者 | 任务恢复及通知确认 |
| 数据粒度 | 统计期加刷新 UUID |
| 唯一键 | period_type, period_start, refresh_id |
| 分区、分桶及保留 | 按 period_type 分 4 桶，独立于原始分区保留 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| period_type | VARCHAR(8) | 否 | 未声明 | 唯一键 | 统计周期，HOUR 表示小时用量，REQ_HOUR 表示小时请求，DAY 表示日，MONTH 表示月，SCHEDULE 表示每日调度 |
| period_start | DATE | 否 | 未声明 | 唯一键 | 统计周期的开始日期（北京时间） |
| refresh_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | 本次刷新任务的唯一标识（UUID） |
| status | VARCHAR(16) | 否 | 未声明 | — | 刷新任务状态，可取 PENDING、RUNNING、SUCCEEDED、FAILED 或 UNCERTAIN |
| record_json | STRING | 否 | 未声明 | — | 恢复任务所需的输入摘要、分区、Doris 任务 ID 等信息，不含正文或密钥 |
| updated_at | DATETIME(3) | 否 | 未声明 | — | 最近一次状态变更的时间（北京时间） |

## summary_mv_refresh_inputs

**作用：** 记录每次日刷新读取的通知。任务成功后才将这些通知标为已处理。

仅当任务状态为 SUCCEEDED 时，才确认该任务读取的通知。新通知留给下轮。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | usage-worker |
| 读取者 | 通知确认 |
| 数据粒度 | 日期加刷新 UUID 加通知 ID |
| 唯一键 | stat_date, refresh_id, notification_id |
| 分区、分桶及保留 | 按 stat_date 分 4 桶，独立于原始分区保留 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| stat_date | DATE | 否 | 未声明 | 唯一键 | 需要刷新的请求日期（北京时间） |
| refresh_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | 将此通知纳入计算的日刷新任务 UUID |
| notification_id | CHAR(64) | 否 | 未声明 | 唯一键 | 本次日刷新读取的通知 ID，记录后保持不变 |

## summary_mv_refresh_state

**作用：** 记录小时、日和月汇总已覆盖的日期及最近一次成功刷新的状态。

分别记录覆盖缺口、待生成、过期和刷新成功的空结果。成功的空结果表示该期没有符合对应口径的记录。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | usage-worker |
| 读取者 | 查询覆盖和任务状态 |
| 数据粒度 | 统计期 |
| 唯一键 | period_type, period_start |
| 分区、分桶及保留 | 按 period_type 分 4 桶，保留最新成功版本、覆盖范围和月依赖的日版本 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| period_type | VARCHAR(8) | 否 | 未声明 | 唯一键 | 统计周期，HOUR 表示小时用量，REQ_HOUR 表示小时请求，DAY 表示日，MONTH 表示月，SCHEDULE 表示每日调度 |
| period_start | DATE | 否 | 未声明 | 唯一键 | 统计周期的开始日期（北京时间） |
| status | VARCHAR(16) | 否 | 未声明 | — | 统计周期的刷新状态，可取 PENDING、RUNNING、UNCERTAIN、FAILED、SUCCEEDED、GAP 或 EXPIRED |
| record_json | STRING | 否 | 未声明 | — | 记录最近成功的版本、已统计范围、当前任务及月汇总依赖的各日版本 |
| updated_at | DATETIME(3) | 否 | 未声明 | — | 最近一次状态变更的时间（北京时间） |

## observer_ingest_rejections

**作用：** 记录 Observer 直写时未通过校验的事件及原因。

保留拒绝原因及摘要。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Observer |
| 读取者 | 运维诊断 |
| 数据粒度 | 一条来源卷记录和摘要 |
| 唯一键 | record_date, observer_source_id, observer_record_id, payload_hash |
| 分区、分桶及保留 | 按北京时间落盘日期 record_date 动态日分区，按 observer_source_id 分 8 桶。Doris 按动态分区起点 -400 天淘汰旧分区 |
| 实现状态 | 已实现 |
| 定义来源 | [004_observer_direct.sql](../migrations/doris/metering/004_observer_direct.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| record_date | DATE | 否 | 未声明 | 唯一键 | 记录写入本地队列的日期（北京时间） |
| observer_source_id | CHAR(32) | 否 | 未声明 | 唯一键 | 保存在 PVC 上的来源 ID |
| observer_record_id | BIGINT | 否 | 未声明 | 唯一键 | 该持久卷内的 SQLite 记录 ID |
| payload_hash | CHAR(64) | 否 | 未声明 | 唯一键 | 被拒收的原始事件的摘要 |
| reason | VARCHAR(128) | 否 | 未声明 | — | 事件未通过校验的原因码 |
| record_at | DATETIME(3) | 否 | 未声明 | — | 记录写入本地队列的时间（北京时间） |
| ingested_at | DATETIME(3) | 否 | 未声明 | — | 确定本批记录范围的时间（北京时间） |

## observer_batch_receipts

**作用：** 记录 Observer 已完成直写的批次，供恢复时核对。

确认批次的原始事件或拒绝记录、冲突标记及日期通知已可见。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Observer |
| 读取者 | 本地积压恢复及回收 |
| 数据粒度 | 一个持久卷上已确定范围的批次 |
| 唯一键 | observer_source_id, batch_id |
| 分区、分桶及保留 | 按来源卷分 4 桶，长期保留 |
| 实现状态 | 已实现 |
| 定义来源 | [004_observer_direct.sql](../migrations/doris/metering/004_observer_direct.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| observer_source_id | CHAR(32) | 否 | 未声明 | 唯一键 | 保存在 PVC 上的来源 ID |
| batch_id | CHAR(64) | 否 | 未声明 | 唯一键 | 由固定批次内容生成的 ID，重试同一批次时保持不变 |
| first_record_id | BIGINT | 否 | 未声明 | — | 本批第一条记录在本地队列中的 ID |
| last_record_id | BIGINT | 否 | 未声明 | — | 本批最后一条记录在本地队列中的 ID |
| notification_count | BIGINT | 否 | 未声明 | — | 本批已确认的日期通知数 |
| notification_digest | CHAR(64) | 否 | 未声明 | — | 本批已确认的日期通知集合的摘要 |
| confirmed_at | DATETIME(3) | 否 | 未声明 | — | 确定本批记录范围的时间 |

## event_conflicts

**作用：** 列出同一观察中内容有冲突的事件及其摘要。

按观察请求和事件 ID 分组，只返回内容变体行数大于 1 的事件，并列出摘要。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | event_details、冲突诊断 |
| 数据粒度 | 同一观察请求和事件 ID 的冲突组 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 跨全部在线日期分区查询，无物理存储 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| event_id | VARCHAR(42) | 否 | —（派生） | — | 事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突 |
| variant_count | BIGINT | 否 | —（派生） | — | 所有在线日期分区中，同一观察 ID 和事件 ID 对应的不同内容版本数。仅显示大于 1 的记录 |
| payload_hashes | ARRAY<CHAR(64)> | 否 | —（派生） | — | 同一事件各版本的摘要集合，供排查冲突使用，不含原始消息 |

## event_details

**作用：** 查看各事件的业务字段及响应耗时。

直接从 events_raw 排除同事件内容冲突并投影业务字段，按网关时间事实派生 TTFT/TPOT；请求级冲突还需通过 requests 判断。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 明细查询、requests |
| 数据粒度 | 一条内容无冲突的事件 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 无物理存储，继承基础表在线范围 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| event_id | VARCHAR(42) | 否 | —（派生） | — | 事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突 |
| payload_hash | CHAR(64) | 否 | —（派生） | — | 规范化事件 JSON 的 SHA-256 摘要。相同事件重复写入时去重，内容不同时保留各版本 |
| schema_version | INT | 否 | —（派生） | — | 事件格式版本，当前为 1。Consumer 遇到未知版本时暂停消费相应分区 |
| event_type | VARCHAR(32) | 否 | —（派生） | — | request_started 表示请求开始，usage_observed 表示观察结果。两者合计一次请求 |
| x_request_id | VARCHAR(128) | 是 | —（派生） | — | 网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重 |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 请求到达时的 User-Agent，未知时为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map |
| observation_scope | VARCHAR(32) | 否 | —（派生） | — | 观察范围固定为 gateway_response，只记录网关可见的响应，无法覆盖所有上游重试 |
| producer_id | VARCHAR(128) | 否 | —（派生） | — | 生成事件的 Observer 实例 ID，部署时取 Pod UID |
| gateway_instance_id | VARCHAR(128) | 否 | —（派生） | — | 接收请求的网关实例。格式为命名空间/Pod 名称，旧记录可能使用 Pod UID |
| config_version | VARCHAR(128) | 否 | —（派生） | — | 请求开始时生效的采集配置版本。Observer 和 Consumer 均需登记此版本 |
| adapter_id | VARCHAR(64) | 否 | —（派生） | — | 解析响应所用的协议适配器，当前为 chat_completions_v1 |
| route_name | VARCHAR(128) | 否 | —（派生） | — | Envoy 实际匹配的 HTTP 路由名，读取失败时为 unknown。仅用于诊断，不能据此判断 VirtualService 或归属 |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：local、mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 按来源、集群、环境及服务归属计算的 SHA-256 摘要。未知时为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：auth、mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 按客户来源、部署环境、密钥摘要和客户 ID 计算的 SHA-256 摘要。未知时为 NULL |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的服务 ID，未知时为 NULL |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 有效请求密钥的 SHA-256 小写十六进制摘要，缺失或非法为 NULL，历史值可能为客户接口 ID |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户查询或认证返回的客户 ID，未知为 NULL，不影响密钥摘要 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游 |
| identity_status | VARCHAR(16) | 否 | —（派生） | — | 密钥摘要和客户信息完整时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期 |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |
| first_output_elapsed_us | BIGINT | 是 | —（派生） | — | 从网关收到请求头到首次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL |
| last_output_elapsed_us | BIGINT | 是 | —（派生） | — | 从网关收到请求头到最后一次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL |
| observation_ended_at_ms | BIGINT | 是 | —（派生） | — | Observer 停止观察的 Unix 毫秒时间戳，可能与业务结束时间不同。开始事件中为 NULL |
| request_finished_at_ms | BIGINT | 是 | —（派生） | — | 网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL |
| event_created_at_ms | BIGINT | 否 | —（派生） | — | Observer 创建事件的 Unix 毫秒时间戳，不用于确定请求的统计日期 |
| request_model | VARCHAR(1024) | 是 | —（派生） | — | 从请求正文提取的模型名或 ID，缺失或无效时为 NULL |
| request_body | MAP<STRING,STRING> | 是 | —（派生） | — | Observer 按配置从请求正文提取的字段，仅用于开始事件。键为配置别名，值为按长度限制截取的文本，无有效字段时为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL |
| http_status | SMALLINT | 是 | —（派生） | — | 网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL |
| upstream_attempt_count | INT | 是 | —（派生） | — | 网关确认的上游尝试次数，未知时为 NULL。不能据此推算重试消耗的 token |
| response_flags | STRING | 是 | —（派生） | — | 网关响应标志。无法确认或未列入白名单时为 NULL |
| response_code_details | STRING | 是 | —（派生） | — | 白名单内的网关响应诊断码，未知时为 NULL。此字段不保存错误原文 |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL |
| terminal_observed | TINYINT | 否 | —（派生） | — | 收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL |
| observation_status | VARCHAR(16) | 是 | —（派生） | — | 观察完整度可取 complete、partial 或 unknown，与 HTTP 请求是否成功无关。开始事件中为 NULL |
| usage_status | VARCHAR(16) | 否 | —（派生） | — | 响应事件可取 known、partial、unknown 或 conflict。开始事件在开启正文采集时为 partial 或 unknown，关闭时为 not_applicable |
| usage_eligible | TINYINT | 否 | —（派生） | — | 采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则 |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| input_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 estimated 或 unknown，关闭时为 NULL |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| output_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| cached_read_tokens | BIGINT | 是 | —（派生） | — | 缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_read_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 缓存读取 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| cached_write_tokens | BIGINT | 是 | —（派生） | — | 缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_write_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 缓存写入 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| reasoning_tokens | BIGINT | 是 | —（派生） | — | 推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reasoning_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 推理 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| reported_total_tokens | BIGINT | 是 | —（派生） | — | 服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reported_total_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 服务单独上报的总 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| ttft_ms | DOUBLE | 是 | —（派生） | — | 从收到请求头到首次有效输出的耗时（毫秒），无法测量时为 NULL |
| tpot_ms | DOUBLE | 是 | —（派生） | — | 每个输出 token 的平均耗时（毫秒）。计算方法为首末有效输出的时间差 ÷ (output_tokens - 1)，无法测量时为 NULL |
| raw_usage_json | STRING | 否 | —（派生） | — | 规范化的用量 JSON，最多 4096 字节。仅保留白名单内的数值字段，排除正文和密钥 |
| raw_usage_truncated | TINYINT | 否 | —（派生） | — | 用量 JSON 是否因超出长度限制而被截断。1 表示已截断，0 表示未截断 |
| anomaly_codes | ARRAY<VARCHAR(64)> | 否 | —（派生） | — | 按固定列表选取的异常码，已去重并排序，不含错误原文 |

## requests

**作用：** 跨日期合并开始和结果事件，按请求排查冲突。

合并开始/结果事件并检查内容、开始时间、日期、归属及持久冲突标记。它保留冲突行，通过 has_conflict 标识；冲突行的聚合归属不能作为可信归属使用。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 请求诊断 |
| 数据粒度 | 一个观察请求，跨在线日期聚合 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 无物理存储，查询会涉及全部在线日期证据 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 请求到达时的 User-Agent，未知时为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map |
| start_variants | BIGINT | 否 | —（派生） | — | 同一次观察中开始事件的不同版本数。大于 1 表示内容冲突，不能用作调用次数 |
| usage_variants | BIGINT | 否 | —（派生） | — | 同一次观察中结果事件的不同版本数。0 表示未观察到结果，大于 1 表示内容冲突 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期 |
| x_request_id | VARCHAR(128) | 是 | —（派生） | — | 网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户查询或认证返回的客户 ID，未知为 NULL，不影响密钥摘要 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的服务 ID，未知时为 NULL |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：local、mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 按来源、集群、环境及服务归属计算的 SHA-256 摘要。未知时为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：auth、mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 按客户来源、部署环境、密钥摘要和客户 ID 计算的 SHA-256 摘要。未知时为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL |
| usage_status | STRING | 是 | —（派生） | — | 结果事件的用量状态。缺少结果时为 not_observed，存在多个版本时为 conflict |
| observation_status | STRING | 是 | —（派生） | — | 结果事件的观察完整度。缺少结果时为 not_observed，存在多个版本时为 conflict |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| request_finished_at_ms | BIGINT | 是 | —（派生） | — | 网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL |
| terminal_observed | TINYINT | 是 | —（派生） | — | 收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL |
| ttft_ms | DOUBLE | 是 | —（派生） | — | 无冲突请求的首次有效输出耗时（毫秒） |
| tpot_ms | DOUBLE | 是 | —（派生） | — | 无冲突请求平均每个输出 token 的耗时（毫秒） |
| has_conflict | TINYINT | 否 | —（派生） | — | 请求的内容、时间、日期或归属有冲突，或已有持久冲突标记时为 1，否则为 0。统计时排除值为 1 的请求 |

## usage_effective

**作用：** 输入与输出 token 均已知的响应用量明细。

从 events_raw 选取输入与输出 token 均非 NULL 的 usage_observed 事件，保留零值，再按 request_conflict_ids 排除已标记的观察。符合条件的响应即使缺少结束标记也会入选。存在冲突的响应在标记写入前可能暂时可见。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 用量明细查询、usage_hourly_mv、usage_hourly_realtime、usage_daily_mv |
| 数据粒度 | 一条未命中持久冲突标记的结果事件 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 无物理存储，继承基础表在线范围 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| event_id | VARCHAR(42) | 否 | —（派生） | — | 事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突 |
| payload_hash | CHAR(64) | 否 | —（派生） | — | 规范化事件 JSON 的 SHA-256 摘要。相同事件重复写入时去重，内容不同时保留各版本 |
| schema_version | INT | 否 | —（派生） | — | 事件格式版本，当前为 1。Consumer 遇到未知版本时暂停消费相应分区 |
| event_type | VARCHAR(32) | 否 | —（派生） | — | request_started 表示请求开始，usage_observed 表示观察结果。两者合计一次请求 |
| x_request_id | VARCHAR(128) | 是 | —（派生） | — | 网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重 |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 请求到达时的 User-Agent，未知时为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map |
| observation_scope | VARCHAR(32) | 否 | —（派生） | — | 观察范围固定为 gateway_response，只记录网关可见的响应，无法覆盖所有上游重试 |
| producer_id | VARCHAR(128) | 否 | —（派生） | — | 生成事件的 Observer 实例 ID，部署时取 Pod UID |
| gateway_instance_id | VARCHAR(128) | 否 | —（派生） | — | 接收请求的网关实例。格式为命名空间/Pod 名称，旧记录可能使用 Pod UID |
| config_version | VARCHAR(128) | 否 | —（派生） | — | 请求开始时生效的采集配置版本。Observer 和 Consumer 均需登记此版本 |
| adapter_id | VARCHAR(64) | 否 | —（派生） | — | 解析响应所用的协议适配器，当前为 chat_completions_v1 |
| route_name | VARCHAR(128) | 否 | —（派生） | — | Envoy 实际匹配的 HTTP 路由名，读取失败时为 unknown。仅用于诊断，不能据此判断 VirtualService 或归属 |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：local、mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 按来源、集群、环境及服务归属计算的 SHA-256 摘要。未知时为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：auth、mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 按客户来源、部署环境、密钥摘要和客户 ID 计算的 SHA-256 摘要。未知时为 NULL |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的服务 ID，未知时为 NULL |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 有效请求密钥的 SHA-256 小写十六进制摘要，缺失或非法为 NULL，历史值可能为客户接口 ID |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户查询或认证返回的客户 ID，未知为 NULL，不影响密钥摘要 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游 |
| identity_status | VARCHAR(16) | 否 | —（派生） | — | 密钥摘要和客户信息完整时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期 |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |
| first_output_elapsed_us | BIGINT | 是 | —（派生） | — | 从网关收到请求头到首次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL |
| last_output_elapsed_us | BIGINT | 是 | —（派生） | — | 从网关收到请求头到最后一次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL |
| observation_ended_at_ms | BIGINT | 是 | —（派生） | — | Observer 停止观察的 Unix 毫秒时间戳，可能与业务结束时间不同。开始事件中为 NULL |
| request_finished_at_ms | BIGINT | 是 | —（派生） | — | 网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL |
| event_created_at_ms | BIGINT | 否 | —（派生） | — | Observer 创建事件的 Unix 毫秒时间戳，不用于确定请求的统计日期 |
| request_model | VARCHAR(1024) | 是 | —（派生） | — | 从请求正文提取的模型名或 ID，缺失或无效时为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL |
| http_status | SMALLINT | 是 | —（派生） | — | 网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL |
| upstream_attempt_count | INT | 是 | —（派生） | — | 网关确认的上游尝试次数，未知时为 NULL。不能据此推算重试消耗的 token |
| response_flags | STRING | 是 | —（派生） | — | 网关响应标志。无法确认或未列入白名单时为 NULL |
| response_code_details | STRING | 是 | —（派生） | — | 白名单内的网关响应诊断码，未知时为 NULL。此字段不保存错误原文 |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL |
| terminal_observed | TINYINT | 否 | —（派生） | — | 收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL |
| observation_status | VARCHAR(16) | 是 | —（派生） | — | 观察完整度可取 complete、partial 或 unknown，与 HTTP 请求是否成功无关。开始事件中为 NULL |
| usage_status | VARCHAR(16) | 否 | —（派生） | — | 响应事件可取 known、partial、unknown 或 conflict。开始事件在开启正文采集时为 partial 或 unknown，关闭时为 not_applicable |
| usage_eligible | TINYINT | 否 | —（派生） | — | 采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则 |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| input_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 estimated 或 unknown，关闭时为 NULL |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| output_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| cached_read_tokens | BIGINT | 是 | —（派生） | — | 缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_read_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 缓存读取 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| cached_write_tokens | BIGINT | 是 | —（派生） | — | 缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_write_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 缓存写入 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| reasoning_tokens | BIGINT | 是 | —（派生） | — | 推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reasoning_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 推理 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| reported_total_tokens | BIGINT | 是 | —（派生） | — | 服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reported_total_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 服务单独上报的总 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL |
| ttft_ms | DOUBLE | 是 | —（派生） | — | 从收到请求头到首次有效输出的耗时（毫秒），无法测量时为 NULL |
| tpot_ms | DOUBLE | 是 | —（派生） | — | 每个输出 token 的平均耗时（毫秒）。计算方法为首末有效输出的时间差 ÷ (output_tokens - 1)，无法测量时为 NULL |
| raw_usage_json | STRING | 否 | —（派生） | — | 规范化的用量 JSON，最多 4096 字节。仅保留白名单内的数值字段，排除正文和密钥 |
| raw_usage_truncated | TINYINT | 否 | —（派生） | — | 用量 JSON 是否因超出长度限制而被截断。1 表示已截断，0 表示未截断 |
| anomaly_codes | ARRAY<VARCHAR(64)> | 否 | —（派生） | — | 按固定列表选取的异常码，已去重并排序，不含错误原文 |

## request_statistics

**作用：** 按北京时间的请求日期检查用量来源和冲突。

按日期和 observation_id 合并开始与结果事件，保留未知归属。输入和输出 token 及其来源均取结果事件。statistics_usage_eligible 和 has_conflict 用于请求诊断。当前日汇总通过 usage_effective 按持久冲突标记排除响应。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 请求诊断、request_hourly_mv、request_hourly_realtime |
| 数据粒度 | 日期加观察请求 ID |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 继承原始日分区范围 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 请求到达时的 User-Agent，未知时为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map |
| start_variants | BIGINT | 否 | —（派生） | — | 同一次观察中开始事件的不同版本数。大于 1 表示内容冲突，不能用作调用次数 |
| usage_variants | BIGINT | 否 | —（派生） | — | 同一次观察中结果事件的不同版本数。0 表示未观察到结果，大于 1 表示内容冲突 |
| started_count | BIGINT | 否 | —（派生） | — | 同一天内同一观察 ID 对应的不同开始时间数。大于 1 表示时间冲突 |
| identity_count | BIGINT | 否 | —（派生） | — | 同一天内同一观察 ID 对应的不同快照数。按归属、部署和用户信息等 17 项比较，大于 1 表示冲突 |
| name_count | BIGINT | 否 | —（派生） | — | 同一请求对应的不同名称组合数。大于 1 表示名称冲突 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户查询或认证返回的客户 ID，未知为 NULL，不影响密钥摘要 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 有效请求密钥的 SHA-256 小写十六进制摘要，缺失或非法为 NULL，历史值可能为客户接口 ID |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务查询或独立网关提供的服务 ID，未知时为 NULL |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：local、mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 按来源、集群、环境及服务归属计算的 SHA-256 摘要。未知时为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：auth、mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 按客户来源、部署环境、密钥摘要和客户 ID 计算的 SHA-256 摘要。未知时为 NULL |
| identity_status | VARCHAR(16) | 否 | —（派生） | — | 密钥摘要和客户信息完整时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果 |
| request_model | VARCHAR(1024) | 是 | —（派生） | — | 从请求正文提取的模型名或 ID，缺失或无效时为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL |
| usage_eligible | TINYINT | 是 | —（派生） | — | 采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则 |
| http_status | SMALLINT | 是 | —（派生） | — | 网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL |
| terminal_observed | TINYINT | 是 | —（派生） | — | 收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| input_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入 token 来源取自结果事件，可为 reported 或 unknown。只有开始事件时为 NULL |
| output_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出 token 来源取自结果事件，可为 reported 或 unknown。只有开始事件时为 NULL |
| cached_read_tokens | BIGINT | 是 | —（派生） | — | 缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| cached_write_tokens | BIGINT | 是 | —（派生） | — | 缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reasoning_tokens | BIGINT | 是 | —（派生） | — | 推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| reported_total_tokens | BIGINT | 是 | —（派生） | — | 服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零 |
| statistics_usage_eligible | TINYINT | 否 | —（派生） | — | 按当前质量规则重新检查结果事件，供请求诊断使用。客户身份未知不影响判断，原始事件保持不变 |
| has_conflict | TINYINT | 否 | —（派生） | — | 同一天内事件版本、时间或归属冲突，或已有跨日期冲突标记时为 1，否则为 0。此标记用于请求诊断 |
| model | STRING | 否 | —（派生） | — | 统计时优先使用响应模型，其次使用请求模型。两者均缺失时用空字符串表示未知 |
| usage_source | STRING | 否 | —（派生） | — | 按用量来源分组，可取 reported、unknown、missing 或 mixed。estimated_model 和 estimated_generic 为预留的估算类别 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 请求开始时间，Unix 毫秒 |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 响应结束状态，未收到结果时为 NULL |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |

## usage_hourly

**作用：** 仅展示 HOUR 状态成功且早于 coverage_end 的小时。。

仅展示 HOUR 状态成功且早于 coverage_end 的小时。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 小时统计查询、usage_hourly_all |
| 数据粒度 | 北京时间整点加十二个统计维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 继承小时物化视图的日分区范围 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求 |

## request_hourly

**作用：** 仅展示 REQ_HOUR 状态成功且早于 coverage_end 的小时。

仅展示 REQ_HOUR 状态成功且早于 coverage_end 的小时

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 请求和错误趋势查询、request_hourly_all |
| 数据粒度 | 北京时间整点、归属、模型及响应状态 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 继承请求小时物化视图的日分区范围 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(65533) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(65533) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(65533) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(65533) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(65533) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求 |
| api_key_id | VARCHAR(65533) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(65533) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求 |
| service_name | VARCHAR(65533) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(65533) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(65533) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | STRING | 否 | —（派生） | — | 优先使用响应模型，其次为请求模型，均未知时为空字符串 |
| http_status | SMALLINT | 是 | —（派生） | — | 网关观察到的 HTTP 状态码，未知时为 NULL |
| business_outcome | VARCHAR(65533) | 是 | —（派生） | — | 响应结束状态，未收到结果时为 NULL |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |
| request_count | BIGINT | 否 | —（派生） | — | 无冲突观察数，包含没有有效用量或尚未观察到结果的请求 |

## usage_hourly_realtime

**作用：** 按 HOUR 发布边界聚合 usage_effective 中未汇总的小时。

按 HOUR 发布边界聚合 usage_effective 中未汇总的小时

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 查询时计算 |
| 读取者 | usage_hourly_all、实时用量查询 |
| 数据粒度 | 北京时间整点加十二个用量维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 仅北京时间当天，无物理存储 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求 |

## usage_hourly_all

**作用：** 合并 usage_hourly 和 usage_hourly_realtime，查询当天时按 request_date 筛选。

合并 usage_hourly 和 usage_hourly_realtime，查询当天时按 request_date 筛选

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 查询时计算 |
| 读取者 | 小时用量趋势及当天累计查询 |
| 数据粒度 | 北京时间整点加十二个用量维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 已发布的小时及当天实时部分，无物理存储 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求 |

## request_hourly_realtime

**作用：** 按 REQ_HOUR 发布边界聚合 request_statistics 中未汇总的无冲突请求。

按 REQ_HOUR 发布边界聚合 request_statistics 中未汇总的无冲突请求

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 查询时计算 |
| 读取者 | request_hourly_all、实时请求查询 |
| 数据粒度 | 北京时间整点、归属、模型及响应状态 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 仅北京时间当天，无物理存储 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | STRING | 否 | —（派生） | — | 优先使用响应模型，其次为请求模型，均未知时为空字符串 |
| http_status | SMALLINT | 是 | —（派生） | — | 网关观察到的 HTTP 状态码，未知时为 NULL |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 响应结束状态，未收到结果时为 NULL |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |
| request_count | BIGINT | 否 | —（派生） | — | 无冲突观察数，包含没有有效用量或尚未观察到结果的请求 |

## request_hourly_all

**作用：** 合并 request_hourly 和 request_hourly_realtime，查询当天时按 request_date 筛选。

合并 request_hourly 和 request_hourly_realtime，查询当天时按 request_date 筛选

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 查询时计算 |
| 读取者 | 小时请求和错误趋势查询 |
| 数据粒度 | 北京时间整点、归属、模型及响应状态 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 已发布的小时及当天实时部分，无物理存储 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | STRING | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | STRING | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | STRING | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | STRING | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | STRING | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求 |
| api_key_id | STRING | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | STRING | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求 |
| service_name | STRING | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | STRING | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | STRING | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | STRING | 否 | —（派生） | — | 优先使用响应模型，其次为请求模型，均未知时为空字符串 |
| http_status | SMALLINT | 是 | —（派生） | — | 网关观察到的 HTTP 状态码，未知时为 NULL |
| business_outcome | STRING | 是 | —（派生） | — | 响应结束状态，未收到结果时为 NULL |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |
| request_count | BIGINT | 否 | —（派生） | — | 无冲突观察数，包含没有有效用量或尚未观察到结果的请求 |

## usage_daily_mv

**作用：** 按天汇总有效用量，保留归属未知的记录。仅手动刷新已结束的日期。

仅刷新已结束日期。每条 usage_effective 记录为 usage_record_count 贡献 1，只有开始事件或缺失有效用量时不生成分组。model 取 response_model，缺失为 NULL。usage_source 取 input_tokens_source。三个名称均参与分组，未知保持 NULL。公共统计含未知客户。客户/API Key 报表过滤未知归属，服务及供应商按已知 ID 查询。

| 属性 | 说明 |
| --- | --- |
| 类型 | 异步物化视图，手动分区刷新 |
| 写入者 | usage-worker 显式刷新 |
| 读取者 | 日统计查询、usage_monthly_mv |
| 数据粒度 | 北京时间日期加十二个统计维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶，保留前 12 个完整北京时间月加当月 |
| 实现状态 | 已实现，生产验收待完成 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求 |

## usage_monthly_mv

**作用：** 按自然月累加已确认的日汇总结果。

按月首和相同十二个维度累加日物化视图的指标，当前月累计到昨日。三个名称与对应 ID 一起参与分组。

| 属性 | 说明 |
| --- | --- |
| 类型 | 异步物化视图，手动分区刷新 |
| 写入者 | usage-worker 在日成功后刷新 |
| 读取者 | 月统计查询 |
| 数据粒度 | 北京时间月首加十二个统计维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 按 request_month 自然月分区，按 customer_id、api_key_id、service_id 分 8 桶，随日视图同步过期 |
| 实现状态 | 已实现，生产验收待完成 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_month | DATE | 否 | —（派生） | — | 统计月份的第一天，按北京时间计算 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求 |

## usage_hourly_mv

**作用：** 按请求开始小时汇总有效用量。按天刷新，查询已结束小时请使用 usage_hourly。

按请求开始小时汇总有效用量。底层分区可能包含尚未结束的小时。

| 属性 | 说明 |
| --- | --- |
| 类型 | 异步物化视图，手动分区刷新 |
| 写入者 | usage-worker 每小时刷新 |
| 读取者 | usage_hourly |
| 数据粒度 | 北京时间整点加十二个统计维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶，随日视图同步过期 |
| 实现状态 | 已实现，生产验收待完成 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求 |

## request_hourly_mv

**作用：** 按请求开始小时、归属和响应状态统计无冲突请求数。

按请求开始时间统计无冲突观察。缺少结果、状态码或 Token 用量仍计入请求数。

| 属性 | 说明 |
| --- | --- |
| 类型 | 异步物化视图，手动分区刷新 |
| 写入者 | usage-worker 每小时刷新 |
| 读取者 | request_hourly |
| 数据粒度 | 北京时间整点、归属、模型及响应状态 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶 |
| 实现状态 | 已实现，生产验收待完成 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 按北京时间计算的请求日期 |
| request_hour | DATETIME | 是 | —（派生） | — | 北京时间请求开始小时的整点，包含该整点，不含下一整点 |
| cluster_name | VARCHAR(65533) | 否 | —（派生） | — | Observer 配置中的集群名，业务请求无法覆盖 |
| deployment_environment | VARCHAR(65533) | 否 | —（派生） | — | Observer 配置中的部署环境，取值为 prd、stg 或 dev |
| user_id | VARCHAR(65533) | 是 | —（派生） | — | 客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求 |
| customer_id | VARCHAR(65533) | 是 | —（派生） | — | 客户 ID。未知时为 NULL，生成客户报表时需排除这些记录 |
| provider_id | VARCHAR(65533) | 是 | —（派生） | — | 供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求 |
| api_key_id | VARCHAR(65533) | 是 | —（派生） | — | 稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录 |
| service_id | VARCHAR(65533) | 是 | —（派生） | — | 服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求 |
| service_name | VARCHAR(65533) | 是 | —（派生） | — | 服务名称，与 ID 一起参与分组，未知时为 NULL |
| customer_name | VARCHAR(65533) | 是 | —（派生） | — | 客户名称，与 ID 一起参与分组，未知时为 NULL |
| provider_name | VARCHAR(65533) | 是 | —（派生） | — | 供应商名称，与 ID 一起参与分组，未知时为 NULL |
| model | STRING | 否 | —（派生） | — | 优先使用响应模型，其次为请求模型，均未知时为空字符串 |
| http_status | SMALLINT | 是 | —（派生） | — | 网关观察到的 HTTP 状态码，未知时为 NULL |
| business_outcome | VARCHAR(65533) | 是 | —（派生） | — | 响应结束状态，未收到结果时为 NULL |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 是否为流式响应，未知时为 NULL |
| request_count | BIGINT | 否 | —（派生） | — | 无冲突观察数，包含没有有效用量或尚未观察到结果的请求 |

## 初始化与文档再生成

新库按 001_init.sql → 002_consumer_coordination.sql → 003_usage_summaries.sql → 004_observer_direct.sql 初始化，直接创建当前结构。

存量库按已有结构选择升级脚本。执行前将 SQL 渲染到目标库，具体顺序和核验步骤见[数据库初始化](../deploy/doris/README.md)。

- 启用 Observer 直写时，执行 [004_observer_direct.sql](../migrations/doris/upgrades/004_observer_direct.sql)，确认 Observer 来源列已添加且 Kafka 坐标允许 NULL。
- 更新有效用量视图和日/月汇总时，先暂停 usage-worker，等待在途刷新结束并处理未决任务。依次执行 [005_usage_effective.sql](../migrations/doris/upgrades/005_usage_effective.sql) 和 [006_usage_summaries.sql](../migrations/doris/upgrades/006_usage_summaries.sql)。006 重建日/月物化视图并清空刷新覆盖状态，原始事件、通知和刷新审计继续保留。新版 Worker 从在线原始分区重算汇总。
- 升级到名称与 ID 联合分组时，暂停 usage-worker 并等待在途任务结束，执行 [009_usage_summary_names.sql](../migrations/doris/upgrades/009_usage_summary_names.sql)，再执行 010 迁移。

- 启用请求正文字段采集时，执行 [007_request_body_column.sql](../migrations/doris/upgrades/007_request_body_column.sql)，确认列变更完成后执行 [008_request_body_event_details.sql](../migrations/doris/upgrades/008_request_body_event_details.sql)。

- 新增小时统计时，暂停 Worker 并等待在途任务结束，在 009 基础上执行 [010_usage_hourly.sql](../migrations/doris/upgrades/010_usage_hourly.sql)，再执行 [011_request_hourly.sql](../migrations/doris/upgrades/011_request_hourly.sql) 并更新 Worker 和 CronJob。

- 完成 011 后执行 [012_hourly_realtime.sql](../migrations/doris/upgrades/012_hourly_realtime.sql)，仅新增四个普通视图，无需重建物化视图。

修改字段或注释后，在隔离空库执行全部初始化脚本，再读取该库元数据生成文档：

```sh
python3 scripts/doris_schema.py document --database metering_schema_test > docs/doris-database-schema.md
make test
```

文档生成只读取元数据，要求目标库与初始化 SQL 的对象清单、列顺序和注释一致，并校验实体表字段的类型与可空性。字段字典保留 SQL COMMENT 原文，对象职责、查询口径和保留策略在生成器中维护。

相关说明：[数据库初始化](../deploy/doris/README.md)、[Kafka 事件字段](kafka-event-integration-guide.md)、[小时、日、月汇总口径](spec/daily-monthly-summary-design.md)、[协调与恢复协议](doris-summary-coordination.md)。
