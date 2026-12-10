# Doris 数据库表与字段说明

本文描述当前唯一采集模型，面向开发、运维和数据使用者。实体表的类型、键、说明来自仓库 DDL；视图类型及可空性按 SQL 和既有类型推导，需在目标 Doris 4.1.3 核验。整数显示宽度和 DECIMALV3 名称归一化为 SQL 类型。

覆盖 12 张实体表、145 个实体字段，以及 5 个逻辑视图、216 个逻辑视图字段，以及 2 个异步物化视图。本地 Consumer 与直写 Observer 均可写入 metering_development。新库从初始化脚本创建，存量库可执行对应的独立升级脚本。

## 使用口径

- 一个观察请求最多包含 request_started、usage_observed 两类事件；查询调用量按 observation_id 统计，不能按事件行数统计。logical_request_id 保存可空、可重复的客户端 ID，x_request_id 保存网关可见的 X-Request-Id。
- 原始用量 NULL 表示未知，0 表示已知零。缓存、推理子项已包含在对应的输入或输出 token 总量中。请求开始事件的输入 token 估算用于诊断，日/月汇总以 usage_effective 的响应记录为准。
- Observer 支持 HTTP/HTTPS 归属查询，环境仅接受 prd/stg/dev；ID 与服务、供应商和客户名称作为请求快照保存。默认缓存成功结果 30 分钟，瞬时故障最多再沿用 15 分钟并保持 mapped；明确错误作废旧值。名称可能来自缓存，历史记录不补写；空 URI 或无可用结果侧为 NULL。
- 采集范围由 Wasm 的 accepted_request_hosts 统一筛选；无效或不匹配的 Host 不产生观察事件，Observer / Consumer 不做服务或 Host 白名单过滤，历史诊断仍按原契约保存。
- 观察取消后保留已完成的单侧归属，未返回侧在原查询截止时间复核旧值回退资格；无法回退时标为 lookup_timeout，快照冻结后不接受迟到回写。
- 业务日期按北京时间；*_at_ms 为标准 Unix 毫秒，数值不作时区偏移，*_elapsed_us 为相对网关请求头的微秒耗时，ttft_ms/tpot_ms 是视图派生毫秒值；DATETIME(3) 是北京时间审计时间。offset 仅在同一 topic/分区比较，first/last 包含，next 不包含。
- Unique Key 是 Doris 幂等键。下述关系是应用逻辑关联，没有声明数据库外键。协调表不是数据库锁，也不使 Kafka/Doris 成为分布式事务。
- usage-worker 已实现 T+1 日/月物化视图刷新、恢复及自然月清理；统计 HTTP API 尚未实现。本地测试不代表生产验收。

## 表与视图总览

| 名称 | 类型 | 作用 | 实现状态 |
| --- | --- | --- | --- |
| [events_raw](#events_raw) | 实体表 | 规范计量事件事实表；保留同事件不同内容的变体，支撑明细、重放与冲突核验 | 已实现 |
| [request_conflict_ids](#request_conflict_ids) | 实体表 | 请求级持久冲突标记表；证据过期后仍阻止冲突请求重新进入有效统计 | 已实现 |
| [ingest_rejections](#ingest_rejections) | 实体表 | Kafka 消息拒收诊断表；仅保存来源坐标、摘要及固定原因，不保存原始消息 | 已实现 |
| [summary_dirty_notifications](#summary_dirty_notifications) | 实体表 | 日期重算通知表；持久记录新增事件、冲突或修复影响的日期 | 已实现 |
| [consumer_batch_receipts](#consumer_batch_receipts) | 实体表 | 消费批次处理凭据表；证明入库、冲突维护和通知登记已确认可见 | 已实现 |
| [consumer_partition_origins](#consumer_partition_origins) | 实体表 | 消费分区可信起点表；作为连续消费水位和恢复核验的基准 | 已实现 |
| [consumer_partition_gaps](#consumer_partition_gaps) | 实体表 | 消费分区缺口事实表；持久记录无法证明完整覆盖的 offset 区间 | 已实现 |
| [summary_mv_refresh_runs](#summary_mv_refresh_runs) | 实体表 | 物化视图刷新任务审计与恢复 | 已实现 |
| [summary_mv_refresh_inputs](#summary_mv_refresh_inputs) | 实体表 | 物化视图日刷新输入集合；成功任务才确认这些通知 | 已实现 |
| [summary_mv_refresh_state](#summary_mv_refresh_state) | 实体表 | 日月物化视图覆盖与最近成功状态 | 已实现 |
| [observer_ingest_rejections](#observer_ingest_rejections) | 实体表 | Observer 直写校验拒绝记录 | 已实现 |
| [observer_batch_receipts](#observer_batch_receipts) | 实体表 | Observer 直写批次的持久完成凭据 | 已实现 |
| [event_conflicts](#event_conflicts) | 逻辑视图 | 同一观察请求及事件 ID 的内容冲突诊断 | 已实现 |
| [event_details](#event_details) | 逻辑视图 | 事件业务字段明细投影 | 已实现 |
| [requests](#requests) | 逻辑视图 | 跨在线日期合并开始与结果事件的请求级诊断投影 | 已实现 |
| [usage_effective](#usage_effective) | 逻辑视图 | 输入与输出 token 均已知的响应用量明细 | 已实现 |
| [request_statistics](#request_statistics) | 逻辑视图 | 按北京时间请求日期组织的请求诊断投影 | 已实现 |
| [usage_daily_mv](#usage_daily_mv) | 异步物化视图 | 日用量异步物化视图；含未知归属，按已结束日期手动刷新 | 已实现，生产验收待完成 |
| [usage_monthly_mv](#usage_monthly_mv) | 异步物化视图 | 月用量嵌套异步物化视图；直接累加已确认日统计 | 已实现，生产验收待完成 |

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
  usage_effective --> usage_daily_mv
  usage_daily_mv --> usage_monthly_mv
  summary_dirty_notifications --> summary_mv_refresh_inputs
  summary_mv_refresh_inputs --> summary_mv_refresh_runs
  summary_mv_refresh_runs --> summary_mv_refresh_state
```

两种投递模式都按原始或拒收记录、冲突标记、日期通知、批次凭据的顺序写入，并确认可见。凭据可见后，Consumer 提交 Kafka offset，直写 Observer 回收 SQLite 积压。usage-worker 独立刷新并核验汇总。

## events_raw

**作用：** 规范计量事件事实表；保留同事件不同内容的变体，支撑明细、重放与冲突核验。

开始事件与结果事件共用 observation_id。Unique Key 使同内容重放幂等，payload_hash 使不同内容保留。两种投递模式均将 ingested_at 写为批次冻结时间。Kafka 模式填写 Kafka 坐标，直写模式填写 Observer 来源卷和本地记录 ID。启用请求正文字段选择后，request_started 中选中的字段保存为 request_body，并随规范事件保存在 event_json。无有效项的事件及添加该列前的历史行的 request_body 为 NULL。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer 或直写 Observer |
| 读取者 | 冲突核验、明细视图、统计投影 |
| 数据粒度 | 一条规范事件内容变体 |
| 唯一键 | request_date, observation_id, event_id, payload_hash |
| 分区、分桶及保留 | 北京时间请求日期动态分区，保留前 12 个完整月加当月，由 Worker 按月首清理；按观察 ID 分 16 桶 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | 未声明 | 唯一键 | 北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导 |
| observation_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| event_id | VARCHAR(42) | 否 | 未声明 | 唯一键 | 事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突 |
| payload_hash | CHAR(64) | 否 | 未声明 | 唯一键 | 当前规范事件 JSON 的 SHA-256；与事件 ID 共同保留内容变体并实现幂等 |
| schema_version | INT | 否 | 未声明 | — | 唯一事件契约版本，当前为 1；未知版本由 Consumer 暂停对应分区 |
| event_type | VARCHAR(32) | 否 | 未声明 | — | 事件类型：request_started 或 usage_observed；两者合计仍是一次请求 |
| x_request_id | VARCHAR(128) | 是 | 未声明 | — | 网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重 |
| logical_request_id | VARCHAR(128) | 是 | 未声明 | — | Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重 |
| user_id | VARCHAR(512) | 是 | 未声明 | — | 按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL |
| user_agent | VARCHAR(2048) | 是 | 未声明 | — | 标准 User-Agent 请求头快照；未知为 NULL |
| request_headers | MAP<STRING, STRING> | 否 | 未声明 | — | 白名单请求头的小写名称与字符串值；无有效项为空 Map |
| observation_scope | VARCHAR(32) | 否 | 未声明 | — | 观察范围，当前固定 gateway_response，不代表所有隐藏的上游尝试 |
| producer_id | VARCHAR(128) | 否 | 未声明 | — | 生成此事件的 Observer 实例标识，部署时使用实际 Pod UID |
| gateway_instance_id | VARCHAR(128) | 否 | 未声明 | — | 观察请求的网关实例标识，新版为命名空间/Pod名称，历史值可能为Pod UID |
| config_version | VARCHAR(128) | 否 | 未声明 | — | 请求开始时冻结的采集配置版本，需在 Observer 和 Consumer 登记 |
| adapter_id | VARCHAR(64) | 否 | 未声明 | — | 响应协议适配器，当前为 chat_completions_v1 |
| route_name | VARCHAR(128) | 否 | 未声明 | — | 实际 Envoy HTTP 路由名，不可读时为 unknown；仅诊断，不代表 VirtualService 或归属 |
| request_host | VARCHAR(253) | 是 | 未声明 | — | 规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL |
| cluster_name | VARCHAR(128) | 否 | 未声明 | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | 未声明 | — | Observer 固定部署环境：prd、stg 或 dev |
| mapping_status | VARCHAR(32) | 否 | 未声明 | — | 服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| mapping_version | CHAR(64) | 是 | 未声明 | — | 成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | 未声明 | — | 客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| customer_mapping_version | CHAR(64) | 是 | 未声明 | — | 成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL |
| service_id | VARCHAR(128) | 是 | 未声明 | — | 服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值 |
| service_name | VARCHAR(512) | 是 | 未声明 | — | 请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| provider_name | VARCHAR(512) | 是 | 未声明 | — | 请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| customer_name | VARCHAR(512) | 是 | 未声明 | — | 请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| api_key_id | VARCHAR(128) | 是 | 未声明 | — | 客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token |
| customer_id | VARCHAR(128) | 是 | 未声明 | — | 与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID |
| provider_id | VARCHAR(128) | 是 | 未声明 | — | 服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方 |
| identity_status | VARCHAR(16) | 否 | 未声明 | — | 客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定 |
| identity_hash | CHAR(64) | 否 | 未声明 | — | 固定十七项归属与部署及用户快照元组的规范 SHA-256，不含原始密钥或诊断路由 |
| request_started_at_ms | BIGINT | 否 | 未声明 | — | 网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期 |
| response_streaming | BOOLEAN | 是 | 未声明 | — | 响应是否流式；未知为 NULL |
| first_output_elapsed_us | BIGINT | 是 | 未声明 | — | 首个有效生成内容相对请求头的微秒耗时；未知为 NULL |
| last_output_elapsed_us | BIGINT | 是 | 未声明 | — | 最后观测的有效生成内容相对请求头的微秒耗时；未知为 NULL |
| observation_ended_at_ms | BIGINT | 是 | 未声明 | — | Observer 结束观察的 Unix 毫秒时间；start 为 NULL，不等于业务结束时间 |
| request_finished_at_ms | BIGINT | 是 | 未声明 | — | 有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL |
| event_created_at_ms | BIGINT | 否 | 未声明 | — | Observer 创建此事件的 Unix 毫秒时间，不作为请求统计日期 |
| request_model | VARCHAR(1024) | 是 | 未声明 | — | 请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL |
| request_body | MAP<STRING, STRING> | 是 | 未声明 | — | 请求开始事件按 Observer 选择器提取的请求正文字段，键为配置别名，值为截断后的文本；无有效项为 NULL |
| response_model | VARCHAR(1024) | 是 | 未声明 | — | 响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL |
| http_status | SMALLINT | 是 | 未声明 | — | 网关可见的 HTTP 响应状态码；未知或开始事件为 NULL |
| upstream_attempt_count | INT | 是 | 未声明 | — | 网关可靠取得的上游尝试次数；未知为 NULL，不据此推算隐藏消耗 |
| response_flags | STRING | 是 | 未声明 | — | 白名单内的网关响应标志；未可靠取得或未登记时为 NULL |
| response_code_details | STRING | 是 | 未声明 | — | 白名单内的网关响应诊断码；不保存任意错误文本，未知为 NULL |
| business_outcome | VARCHAR(32) | 是 | 未声明 | — | 有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL |
| terminal_observed | TINYINT | 否 | 未声明 | — | 是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL |
| observation_status | VARCHAR(16) | 是 | 未声明 | — | 观察完整度：complete、partial 或 unknown；start 为 NULL，不等于 HTTP 成功 |
| usage_status | VARCHAR(16) | 否 | 未声明 | — | 用量状态：响应为 known/partial/unknown/conflict；请求开启采集为 partial/unknown，关闭为 not_applicable |
| usage_eligible | TINYINT | 否 | 未声明 | — | 这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费 |
| input_tokens | BIGINT | 是 | 未声明 | — | 输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| input_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输入 token 来源：响应为 reported/unknown；请求为 estimated/unknown，关闭请求体采集时为 NULL |
| output_tokens | BIGINT | 是 | 未声明 | — | 输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| output_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输出 token 总量的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| cached_read_tokens | BIGINT | 是 | 未声明 | — | 输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_read_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输入中的缓存读取 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| cached_write_tokens | BIGINT | 是 | 未声明 | — | 输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_write_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输入中的缓存写入 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| reasoning_tokens | BIGINT | 是 | 未声明 | — | 输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reasoning_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 输出中的推理 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| reported_total_tokens | BIGINT | 是 | 未声明 | — | 服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reported_total_tokens_source | VARCHAR(16) | 是 | 未声明 | — | 服务单独上报的总 token 数的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| raw_usage_json | STRING | 否 | 未声明 | — | 仅含白名单数字用量字段的规范 JSON，不含正文或密钥；最多 4096 字节 |
| raw_usage_truncated | TINYINT | 否 | 未声明 | — | 原始用量 JSON 是否因界限截断：1 是、0 否 |
| anomaly_codes | ARRAY<VARCHAR(64)> | 否 | 未声明 | — | 固定、排序且去重的异常码数组；不包含任意错误文本 |
| event_json | STRING | 否 | 未声明 | — | 通过契约校验的规范事件 JSON，用于重放和冲突核验，包含配置选中的请求正文字段 |
| kafka_topic | VARCHAR(249) | 是 | 未声明 | — | Kafka topic，仅 Kafka 投递填写 |
| kafka_partition | INT | 是 | 未声明 | — | Kafka 分区，仅 Kafka 投递填写 |
| kafka_offset | BIGINT | 是 | 未声明 | — | Kafka offset，仅 Kafka 投递填写 |
| ingested_at | DATETIME(3) | 否 | 未声明 | — | Consumer 冻结批次的入库审计时间，北京时间，不作为请求统计日期 |
| observer_source_id | CHAR(32) | 是 | 未声明 | — | Observer 持久卷来源 ID |
| observer_record_id | BIGINT | 是 | 未声明 | — | 来源卷内 SQLite 记录 ID |

## request_conflict_ids

**作用：** 请求级持久冲突标记表；证据过期后仍阻止冲突请求重新进入有效统计。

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
| observation_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| detected_at | DATETIME(3) | 否 | 未声明 | — | Consumer 发现冲突或消费缺口的 北京时间 时间 |

## ingest_rejections

**作用：** Kafka 消息拒收诊断表；仅保存来源坐标、摘要及固定原因，不保存原始消息。

永久非法消息确认诊断写入后才能越过；未知 schema 会暂停分区，不按普通拒收跳过。原始消息不落库。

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
| kafka_record_date | DATE | 否 | 未声明 | 唯一键 | Kafka 消息时间戳对应的 北京时间 日期，用于拒收诊断分区及保留 |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理证据所属的 Kafka topic 名称 |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区编号，offset 只在同一 topic 和分区内比较 |
| kafka_offset | BIGINT | 否 | 未声明 | 唯一键 | 消息在 Kafka 分区内的 offset，0 是有效位置 |
| payload_hash | CHAR(64) | 否 | 未声明 | 唯一键 | 被拒收的原始 Kafka value 字节的 SHA-256，仅保存摘要而不保存原始消息 |
| reason | VARCHAR(64) | 否 | 未声明 | — | 固定原因码，不包含原始消息、密钥或任意错误文本 |
| kafka_record_at | DATETIME(3) | 否 | 未声明 | — | Kafka 消息时间戳对应的 北京时间 时间，不替代请求开始时间 |
| ingested_at | DATETIME(3) | 否 | 未声明 | — | Consumer 冻结批次的入库审计时间，北京时间，不作为请求统计日期 |

## summary_dirty_notifications

**作用：** 日期重算通知表；持久记录新增事件、冲突或修复影响的日期。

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
| stat_date | DATE | 否 | 未声明 | 唯一键 | 日统计或重算通知对应的 北京时间 请求日期 |
| notification_id | CHAR(64) | 否 | 未声明 | 唯一键 | 版本化日期、原因、来源及证据元组的规范 SHA-256，实现重算通知幂等 |
| reason | VARCHAR(32) | 否 | 未声明 | — | 日期通知原因：INGEST、CONFLICT、INITIALIZE 或 REPAIR，不使用任意错误文本 |
| source_id | VARCHAR(512) | 否 | 未声明 | — | 通知来源标识；INGEST 为冻结批次 batch_id，其他原因按各自稳定来源定义 |
| evidence_hash | CHAR(64) | 否 | 未声明 | — | 触发本日期通知的事件或冲突证据集合的规范 SHA-256 |
| kafka_topic | VARCHAR(249) | 是 | 未声明 | — | 事件或处理证据所属的 Kafka topic 名称 |
| kafka_partition | INT | 是 | 未声明 | — | Kafka 分区编号，offset 只在同一 topic 和分区内比较 |
| first_offset | BIGINT | 是 | 未声明 | — | 所记录 Kafka 分区区间的起始 offset，包含该位置 |
| last_offset | BIGINT | 是 | 未声明 | — | 所记录 Kafka 分区批次的最后 offset，包含该位置 |
| created_at | DATETIME(3) | 否 | 未声明 | — | 本条恢复事实或通知的 北京时间 创建审计时间，不参与稳定标识生成 |

## consumer_batch_receipts

**作用：** 消费批次处理凭据表；证明入库、冲突维护和通知登记已确认可见。

原始/拒收、冲突、日期通知和本凭据全部确认可见后才提交 Kafka offset。凭据可能领先于提交，MAX(next_offset) 不能证明连续覆盖。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | 拥有对应分区的 Consumer |
| 读取者 | Consumer 恢复、水位巡检及汇总覆盖核验 |
| 数据粒度 | 一个冻结 Kafka 批次及其通知集合凭据 |
| 唯一键 | kafka_topic, kafka_partition, first_offset, last_offset, batch_id |
| 分区、分桶及保留 | 按 topic/分区分 4 桶；当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理证据所属的 Kafka topic 名称 |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区编号，offset 只在同一 topic 和分区内比较 |
| first_offset | BIGINT | 否 | 未声明 | 唯一键 | 所记录 Kafka 分区区间的起始 offset，包含该位置 |
| last_offset | BIGINT | 否 | 未声明 | 唯一键 | 所记录 Kafka 分区批次的最后 offset，包含该位置 |
| batch_id | CHAR(64) | 否 | 未声明 | 唯一键 | 冻结 Kafka 坐标范围及按 offset 排序的消息摘要和校验分类元组的规范 SHA-256 |
| next_offset | BIGINT | 否 | 未声明 | — | 本批最后 offset 加 1；凭据确认可领先于 Kafka 提交，不能直接当连续已提交水位 |
| notification_count | BIGINT | 否 | 未声明 | — | 该批次实际登记并确认可见的日期通知集合大小，可以为 0 |
| notification_digest | CHAR(64) | 否 | 未声明 | — | 该批次已确认通知集合按日期和通知 ID 排序后的规范 SHA-256 |
| confirmed_at | DATETIME(3) | 否 | 未声明 | — | 批次冻结时记录的 北京时间 审计时间，重试沿用；不代表写入确认完成或 Kafka offset 提交的时间 |

## consumer_partition_origins

**作用：** 消费分区可信起点表；作为连续消费水位和恢复核验的基准。

新组登记最早可用位置，已有组缺可信起点需显式接管；保留多份不兼容起点并阻塞处理，不做最后写入覆盖。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer 分区初始化或显式接管 |
| 读取者 | Consumer 恢复及连续水位巡检 |
| 数据粒度 | 消费组/分区的一份可信起点事实 |
| 唯一键 | group_id, kafka_topic, kafka_partition, origin_id |
| 分区、分桶及保留 | 按 topic/分区分 4 桶；独立保留，当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| group_id | VARCHAR(128) | 否 | 未声明 | 唯一键 | Kafka Consumer 消费组标识，用于隔离各组的可信起点及缺口事实 |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理证据所属的 Kafka topic 名称 |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区编号，offset 只在同一 topic 和分区内比较 |
| origin_id | CHAR(64) | 否 | 未声明 | 唯一键 | 消费组、topic、分区及可信起点等固定事实的规范 SHA-256 |
| initial_offset | BIGINT | 否 | 未声明 | — | 本消费组分区的可信初始 offset，新组取最早可用位置，已有组需显式接管 |
| created_at | DATETIME(3) | 否 | 未声明 | — | 本条恢复事实或通知的 北京时间 创建审计时间，不参与稳定标识生成 |

## consumer_partition_gaps

**作用：** 消费分区缺口事实表；持久记录无法证明完整覆盖的 offset 区间。

记录例如 Kafka 保留期导致的缺口。默认暂停，显式恢复位置必须符合恢复约定；恢复后仍保留历史缺口证据。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Consumer |
| 读取者 | Consumer 恢复、运维及覆盖核验 |
| 数据粒度 | 消费组/分区的一条缺口事实 |
| 唯一键 | group_id, kafka_topic, kafka_partition, gap_id |
| 分区、分桶及保留 | 按 topic/分区分 4 桶；独立保留，当前不自动清理 |
| 实现状态 | 已实现 |
| 定义来源 | [002_consumer_coordination.sql](../migrations/doris/metering/002_consumer_coordination.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| group_id | VARCHAR(128) | 否 | 未声明 | 唯一键 | Kafka Consumer 消费组标识，用于隔离各组的可信起点及缺口事实 |
| kafka_topic | VARCHAR(249) | 否 | 未声明 | 唯一键 | 事件或处理证据所属的 Kafka topic 名称 |
| kafka_partition | INT | 否 | 未声明 | 唯一键 | Kafka 分区编号，offset 只在同一 topic 和分区内比较 |
| gap_id | CHAR(64) | 否 | 未声明 | 唯一键 | 消费组分区缺口固定事实的规范 SHA-256，实现同一缺口幂等记录 |
| first_offset | BIGINT | 否 | 未声明 | — | 所记录 Kafka 分区区间的起始 offset，包含该位置 |
| next_offset | BIGINT | 否 | 未声明 | — | 缺口区间的下一 offset，不包含该位置；与 first_offset 组成左闭右开区间 |
| reason | VARCHAR(64) | 否 | 未声明 | — | 消费缺口固定原因码；恢复新流量不清除此事实或将历史覆盖变为可信 |
| detected_at | DATETIME(3) | 否 | 未声明 | — | Consumer 发现冲突或消费缺口的 北京时间 时间 |

## summary_mv_refresh_runs

**作用：** 物化视图刷新任务审计与恢复。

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
| period_type | VARCHAR(8) | 否 | 未声明 | 唯一键 | 统计期类型 DAY 或 MONTH |
| period_start | DATE | 否 | 未声明 | 唯一键 | 北京时间 统计期起点 |
| refresh_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | 本次刷新 UUID |
| status | VARCHAR(16) | 否 | 未声明 | — | PENDING、RUNNING、SUCCEEDED、FAILED 或 UNCERTAIN |
| record_json | STRING | 否 | 未声明 | — | 任务输入摘要、分区、Doris 任务 ID 及恢复信息，不含正文或密钥 |
| updated_at | DATETIME(3) | 否 | 未声明 | — | 北京时间 最近状态变更时间 |

## summary_mv_refresh_inputs

**作用：** 物化视图日刷新输入集合；成功任务才确认这些通知。

仅确认关联 SUCCEEDED 任务的精确输入。新通知留给下轮。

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
| stat_date | DATE | 否 | 未声明 | 唯一键 | 北京时间 请求日期 |
| refresh_id | VARCHAR(36) | 否 | 未声明 | 唯一键 | 捕获通知的日刷新 UUID |
| notification_id | CHAR(64) | 否 | 未声明 | 唯一键 | 精确捕获的不可变通知 ID |

## summary_mv_refresh_state

**作用：** 日月物化视图覆盖与最近成功状态。

分别记录覆盖缺口、待生成、过期和刷新成功的空结果。空结果表示该期没有有效用量记录。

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
| period_type | VARCHAR(8) | 否 | 未声明 | 唯一键 | 统计期类型 DAY 或 MONTH |
| period_start | DATE | 否 | 未声明 | 唯一键 | 北京时间 统计期起点 |
| status | VARCHAR(16) | 否 | 未声明 | — | PENDING、RUNNING、UNCERTAIN、FAILED、SUCCEEDED、GAP 或 EXPIRED |
| record_json | STRING | 否 | 未声明 | — | 最新成功版本、覆盖、活动任务及月依赖的日版本集合 |
| updated_at | DATETIME(3) | 否 | 未声明 | — | 北京时间 最近状态变更时间 |

## observer_ingest_rejections

**作用：** Observer 直写校验拒绝记录。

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
| record_date | DATE | 否 | 未声明 | 唯一键 | 北京时间落盘日期 |
| observer_source_id | CHAR(32) | 否 | 未声明 | 唯一键 | PVC 中持久化的来源 ID |
| observer_record_id | BIGINT | 否 | 未声明 | 唯一键 | 来源卷内的 SQLite 记录 ID |
| payload_hash | CHAR(64) | 否 | 未声明 | 唯一键 | 原始事件摘要 |
| reason | VARCHAR(128) | 否 | 未声明 | — | 拒绝原因码 |
| record_at | DATETIME(3) | 否 | 未声明 | — | 北京时间落盘时间 |
| ingested_at | DATETIME(3) | 否 | 未声明 | — | 北京时间批次冻结时间 |

## observer_batch_receipts

**作用：** Observer 直写批次的持久完成凭据。

确认批次的原始事件或拒绝记录、冲突标记及日期通知已可见。

| 属性 | 说明 |
| --- | --- |
| 类型 | 实体表，Unique Key Merge-on-Write |
| 写入者 | Observer |
| 读取者 | 本地积压恢复及回收 |
| 数据粒度 | 一个来源卷的冻结批次 |
| 唯一键 | observer_source_id, batch_id |
| 分区、分桶及保留 | 按来源卷分 4 桶，长期保留 |
| 实现状态 | 已实现 |
| 定义来源 | [004_observer_direct.sql](../migrations/doris/metering/004_observer_direct.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| observer_source_id | CHAR(32) | 否 | 未声明 | 唯一键 | PVC 中持久化的来源 ID |
| batch_id | CHAR(64) | 否 | 未声明 | 唯一键 | 确定性冻结批次 ID |
| first_record_id | BIGINT | 否 | 未声明 | — | 批次第一条本地记录 ID |
| last_record_id | BIGINT | 否 | 未声明 | — | 批次最后一条本地记录 ID |
| notification_count | BIGINT | 否 | 未声明 | — | 已确认日期通知数 |
| notification_digest | CHAR(64) | 否 | 未声明 | — | 已确认日期通知集合摘要 |
| confirmed_at | DATETIME(3) | 否 | 未声明 | — | 批次冻结时间 |

## event_conflicts

**作用：** 同一观察请求及事件 ID 的内容冲突诊断。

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
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| event_id | VARCHAR(42) | 否 | —（派生） | — | 事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突 |
| variant_count | BIGINT | 否 | —（派生） | — | 同一观察和事件 ID 在在线日期分区中的内容变体行数，大于 1 才进入此视图 |
| payload_hashes | ARRAY<CHAR(64)> | 否 | —（派生） | — | 同一事件的内容变体摘要集合，用于排查冲突，不含原始消息 |

## event_details

**作用：** 事件业务字段明细投影。

直接从 events_raw 排除同事件内容冲突并投影业务字段，按网关时间事实派生 TTFT/TPOT；请求级冲突还需通过 requests 判断。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 明细查询、requests |
| 数据粒度 | 一个无同事件内容冲突的事件 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 无物理存储，继承基础表在线范围 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导 |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| event_id | VARCHAR(42) | 否 | —（派生） | — | 事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突 |
| payload_hash | CHAR(64) | 否 | —（派生） | — | 当前规范事件 JSON 的 SHA-256；与事件 ID 共同保留内容变体并实现幂等 |
| schema_version | INT | 否 | —（派生） | — | 唯一事件契约版本，当前为 1；未知版本由 Consumer 暂停对应分区 |
| event_type | VARCHAR(32) | 否 | —（派生） | — | 事件类型：request_started 或 usage_observed；两者合计仍是一次请求 |
| x_request_id | VARCHAR(128) | 是 | —（派生） | — | 网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重 |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 标准 User-Agent 请求头快照；未知为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单请求头的小写名称与字符串值；无有效项为空 Map |
| observation_scope | VARCHAR(32) | 否 | —（派生） | — | 观察范围，当前固定 gateway_response，不代表所有隐藏的上游尝试 |
| producer_id | VARCHAR(128) | 否 | —（派生） | — | 生成此事件的 Observer 实例标识，部署时使用实际 Pod UID |
| gateway_instance_id | VARCHAR(128) | 否 | —（派生） | — | 观察请求的网关实例标识，新版为命名空间/Pod名称，历史值可能为Pod UID |
| config_version | VARCHAR(128) | 否 | —（派生） | — | 请求开始时冻结的采集配置版本，需在 Observer 和 Consumer 登记 |
| adapter_id | VARCHAR(64) | 否 | —（派生） | — | 响应协议适配器，当前为 chat_completions_v1 |
| route_name | VARCHAR(128) | 否 | —（派生） | — | 实际 Envoy HTTP 路由名，不可读时为 unknown；仅诊断，不代表 VirtualService 或归属 |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 固定部署环境：prd、stg 或 dev |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方 |
| identity_status | VARCHAR(16) | 否 | —（派生） | — | 客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期 |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 响应是否流式；未知为 NULL |
| first_output_elapsed_us | BIGINT | 是 | —（派生） | — | 首个有效生成内容相对请求头的微秒耗时；未知为 NULL |
| last_output_elapsed_us | BIGINT | 是 | —（派生） | — | 最后观测的有效生成内容相对请求头的微秒耗时；未知为 NULL |
| observation_ended_at_ms | BIGINT | 是 | —（派生） | — | Observer 结束观察的 Unix 毫秒时间；start 为 NULL，不等于业务结束时间 |
| request_finished_at_ms | BIGINT | 是 | —（派生） | — | 有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL |
| event_created_at_ms | BIGINT | 否 | —（派生） | — | Observer 创建此事件的 Unix 毫秒时间，不作为请求统计日期 |
| request_model | VARCHAR(1024) | 是 | —（派生） | — | 请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL |
| request_body | MAP<STRING,STRING> | 是 | —（派生） | — | 请求开始事件按 Observer 选择器提取的请求正文字段，键为配置别名，值为截断后的文本；无有效项为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL |
| http_status | SMALLINT | 是 | —（派生） | — | 网关可见的 HTTP 响应状态码；未知或开始事件为 NULL |
| upstream_attempt_count | INT | 是 | —（派生） | — | 网关可靠取得的上游尝试次数；未知为 NULL，不据此推算隐藏消耗 |
| response_flags | STRING | 是 | —（派生） | — | 白名单内的网关响应标志；未可靠取得或未登记时为 NULL |
| response_code_details | STRING | 是 | —（派生） | — | 白名单内的网关响应诊断码；不保存任意错误文本，未知为 NULL |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL |
| terminal_observed | TINYINT | 否 | —（派生） | — | 是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL |
| observation_status | VARCHAR(16) | 是 | —（派生） | — | 观察完整度：complete、partial 或 unknown；start 为 NULL，不等于 HTTP 成功 |
| usage_status | VARCHAR(16) | 否 | —（派生） | — | 用量状态：响应为 known/partial/unknown/conflict；请求开启采集为 partial/unknown，关闭为 not_applicable |
| usage_eligible | TINYINT | 否 | —（派生） | — | 这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费 |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| input_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入 token 来源：响应为 reported/unknown；请求为 estimated/unknown，关闭请求体采集时为 NULL |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| output_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出 token 总量的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| cached_read_tokens | BIGINT | 是 | —（派生） | — | 输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_read_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入中的缓存读取 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| cached_write_tokens | BIGINT | 是 | —（派生） | — | 输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_write_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入中的缓存写入 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| reasoning_tokens | BIGINT | 是 | —（派生） | — | 输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reasoning_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出中的推理 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| reported_total_tokens | BIGINT | 是 | —（派生） | — | 服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reported_total_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 服务单独上报的总 token 数的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| ttft_ms | DOUBLE | 是 | —（派生） | — | 首有效输出延迟，毫秒；不可测为 NULL |
| tpot_ms | DOUBLE | 是 | —（派生） | — | 请求整体每输出 token 耗时，毫秒；不可测为 NULL |
| raw_usage_json | STRING | 否 | —（派生） | — | 仅含白名单数字用量字段的规范 JSON，不含正文或密钥；最多 4096 字节 |
| raw_usage_truncated | TINYINT | 否 | —（派生） | — | 原始用量 JSON 是否因界限截断：1 是、0 否 |
| anomaly_codes | ARRAY<VARCHAR(64)> | 否 | —（派生） | — | 固定、排序且去重的异常码数组；不包含任意错误文本 |

## requests

**作用：** 跨在线日期合并开始与结果事件的请求级诊断投影。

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
| request_date | DATE | 否 | —（派生） | — | 北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导 |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 标准 User-Agent 请求头快照；未知为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单请求头的小写名称与字符串值；无有效项为空 Map |
| start_variants | BIGINT | 否 | —（派生） | — | 该观察的开始事件内容变体数；大于 1 表示冲突，不是调用次数 |
| usage_variants | BIGINT | 否 | —（派生） | — | 该观察的结果事件内容变体数；0 表示未观察结果，大于 1 表示冲突 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期 |
| x_request_id | VARCHAR(128) | 是 | —（派生） | — | 网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 固定部署环境：prd、stg 或 dev |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL |
| usage_status | STRING | 是 | —（派生） | — | 唯一结果事件的用量状态；无结果为 not_observed，多结果变体为 conflict |
| observation_status | STRING | 是 | —（派生） | — | 唯一结果事件的观察完整度；无结果为 not_observed，多结果变体为 conflict |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| request_finished_at_ms | BIGINT | 是 | —（派生） | — | 有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL |
| terminal_observed | TINYINT | 是 | —（派生） | — | 是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL |
| ttft_ms | DOUBLE | 是 | —（派生） | — | 无请求冲突时的首输出延迟，毫秒 |
| tpot_ms | DOUBLE | 是 | —（派生） | — | 无请求冲突时的每输出 token 耗时，毫秒 |
| has_conflict | TINYINT | 否 | —（派生） | — | 请求是否有内容、时间、日期、归属或持久冲突标记：1 是、0 否；为 1 时禁止用于有效统计 |

## usage_effective

**作用：** 输入与输出 token 均已知的响应用量明细。

从 events_raw 选取输入与输出 token 均非 NULL 的 usage_observed 事件，保留零值，再按 request_conflict_ids 排除已标记的观察。符合条件的响应即使缺少结束标记也会入选。存在冲突的响应在标记写入前可能暂时可见。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 用量明细查询、usage_daily_mv |
| 数据粒度 | 一条未命中持久冲突标记的结果事件 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 无物理存储，继承基础表在线范围 |
| 实现状态 | 已实现 |
| 定义来源 | [001_init.sql](../migrations/doris/metering/001_init.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导 |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| event_id | VARCHAR(42) | 否 | —（派生） | — | 事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突 |
| payload_hash | CHAR(64) | 否 | —（派生） | — | 当前规范事件 JSON 的 SHA-256；与事件 ID 共同保留内容变体并实现幂等 |
| schema_version | INT | 否 | —（派生） | — | 唯一事件契约版本，当前为 1；未知版本由 Consumer 暂停对应分区 |
| event_type | VARCHAR(32) | 否 | —（派生） | — | 事件类型：request_started 或 usage_observed；两者合计仍是一次请求 |
| x_request_id | VARCHAR(128) | 是 | —（派生） | — | 网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重 |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 标准 User-Agent 请求头快照；未知为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单请求头的小写名称与字符串值；无有效项为空 Map |
| observation_scope | VARCHAR(32) | 否 | —（派生） | — | 观察范围，当前固定 gateway_response，不代表所有隐藏的上游尝试 |
| producer_id | VARCHAR(128) | 否 | —（派生） | — | 生成此事件的 Observer 实例标识，部署时使用实际 Pod UID |
| gateway_instance_id | VARCHAR(128) | 否 | —（派生） | — | 观察请求的网关实例标识，新版为命名空间/Pod名称，历史值可能为Pod UID |
| config_version | VARCHAR(128) | 否 | —（派生） | — | 请求开始时冻结的采集配置版本，需在 Observer 和 Consumer 登记 |
| adapter_id | VARCHAR(64) | 否 | —（派生） | — | 响应协议适配器，当前为 chat_completions_v1 |
| route_name | VARCHAR(128) | 否 | —（派生） | — | 实际 Envoy HTTP 路由名，不可读时为 unknown；仅诊断，不代表 VirtualService 或归属 |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 固定部署环境：prd、stg 或 dev |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方 |
| identity_status | VARCHAR(16) | 否 | —（派生） | — | 客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定 |
| request_started_at_ms | BIGINT | 否 | —（派生） | — | 网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期 |
| response_streaming | BOOLEAN | 是 | —（派生） | — | 响应是否流式；未知为 NULL |
| first_output_elapsed_us | BIGINT | 是 | —（派生） | — | 首个有效生成内容相对请求头的微秒耗时；未知为 NULL |
| last_output_elapsed_us | BIGINT | 是 | —（派生） | — | 最后观测的有效生成内容相对请求头的微秒耗时；未知为 NULL |
| observation_ended_at_ms | BIGINT | 是 | —（派生） | — | Observer 结束观察的 Unix 毫秒时间；start 为 NULL，不等于业务结束时间 |
| request_finished_at_ms | BIGINT | 是 | —（派生） | — | 有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL |
| event_created_at_ms | BIGINT | 否 | —（派生） | — | Observer 创建此事件的 Unix 毫秒时间，不作为请求统计日期 |
| request_model | VARCHAR(1024) | 是 | —（派生） | — | 请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL |
| http_status | SMALLINT | 是 | —（派生） | — | 网关可见的 HTTP 响应状态码；未知或开始事件为 NULL |
| upstream_attempt_count | INT | 是 | —（派生） | — | 网关可靠取得的上游尝试次数；未知为 NULL，不据此推算隐藏消耗 |
| response_flags | STRING | 是 | —（派生） | — | 白名单内的网关响应标志；未可靠取得或未登记时为 NULL |
| response_code_details | STRING | 是 | —（派生） | — | 白名单内的网关响应诊断码；不保存任意错误文本，未知为 NULL |
| business_outcome | VARCHAR(32) | 是 | —（派生） | — | 有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL |
| terminal_observed | TINYINT | 否 | —（派生） | — | 是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL |
| observation_status | VARCHAR(16) | 是 | —（派生） | — | 观察完整度：complete、partial 或 unknown；start 为 NULL，不等于 HTTP 成功 |
| usage_status | VARCHAR(16) | 否 | —（派生） | — | 用量状态：响应为 known/partial/unknown/conflict；请求开启采集为 partial/unknown，关闭为 not_applicable |
| usage_eligible | TINYINT | 否 | —（派生） | — | 这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费 |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| input_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入 token 来源：响应为 reported/unknown；请求为 estimated/unknown，关闭请求体采集时为 NULL |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| output_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出 token 总量的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| cached_read_tokens | BIGINT | 是 | —（派生） | — | 输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_read_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入中的缓存读取 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| cached_write_tokens | BIGINT | 是 | —（派生） | — | 输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_write_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入中的缓存写入 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| reasoning_tokens | BIGINT | 是 | —（派生） | — | 输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reasoning_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出中的推理 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| reported_total_tokens | BIGINT | 是 | —（派生） | — | 服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reported_total_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 服务单独上报的总 token 数的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL |
| ttft_ms | DOUBLE | 是 | —（派生） | — | 首有效输出延迟，毫秒；不可测为 NULL |
| tpot_ms | DOUBLE | 是 | —（派生） | — | 请求整体每输出 token 耗时，毫秒；不可测为 NULL |
| raw_usage_json | STRING | 否 | —（派生） | — | 仅含白名单数字用量字段的规范 JSON，不含正文或密钥；最多 4096 字节 |
| raw_usage_truncated | TINYINT | 否 | —（派生） | — | 原始用量 JSON 是否因界限截断：1 是、0 否 |
| anomaly_codes | ARRAY<VARCHAR(64)> | 否 | —（派生） | — | 固定、排序且去重的异常码数组；不包含任意错误文本 |

## request_statistics

**作用：** 按北京时间请求日期组织的请求诊断投影。

按日期和 observation_id 合并开始与结果事件，保留未知归属。输入和输出 token 及其来源均取结果事件。statistics_usage_eligible 和 has_conflict 用于请求诊断。下表 has_conflict 的字段注释沿用旧汇总口径。当前日汇总通过 usage_effective 按持久冲突标记排除响应。

| 属性 | 说明 |
| --- | --- |
| 类型 | 逻辑视图，无物理数据副本 |
| 写入者 | 逻辑视图，无独立写入 |
| 读取者 | 请求诊断 |
| 数据粒度 | 日期加观察请求 ID |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 继承原始日分区范围 |
| 实现状态 | 已实现 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导 |
| observation_id | VARCHAR(36) | 否 | —（派生） | — | Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key |
| logical_request_id | VARCHAR(128) | 是 | —（派生） | — | Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重 |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL |
| user_agent | VARCHAR(2048) | 是 | —（派生） | — | 标准 User-Agent 请求头快照；未知为 NULL |
| request_headers | MAP<STRING,STRING> | 否 | —（派生） | — | 白名单请求头的小写名称与字符串值；无有效项为空 Map |
| start_variants | BIGINT | 否 | —（派生） | — | 该观察的开始事件内容变体数；大于 1 表示冲突，不是调用次数 |
| usage_variants | BIGINT | 否 | —（派生） | — | 该观察的结果事件内容变体数；0 表示未观察结果，大于 1 表示冲突 |
| started_count | BIGINT | 否 | —（派生） | — | 该日期内同一观察的不同开始时间数量；大于 1 表示时间冲突 |
| identity_count | BIGINT | 否 | —（派生） | — | 该日期内同一观察的不同十七项归属与部署及用户快照数量；大于 1 表示冲突 |
| name_count | BIGINT | 否 | —（派生） | — | 同请求不同名称快照元组数量；大于 1 表示冲突 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值 |
| service_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| provider_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| customer_name | VARCHAR(512) | 是 | —（派生） | — | 请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 固定部署环境：prd、stg 或 dev |
| request_host | VARCHAR(253) | 是 | —（派生） | — | 规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL |
| mapping_status | VARCHAR(32) | 否 | —（派生） | — | 服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| mapping_version | CHAR(64) | 是 | —（派生） | — | 成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL |
| customer_mapping_status | VARCHAR(32) | 否 | —（派生） | — | 客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析 |
| customer_mapping_version | CHAR(64) | 是 | —（派生） | — | 成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL |
| identity_status | VARCHAR(16) | 否 | —（派生） | — | 客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定 |
| request_model | VARCHAR(1024) | 是 | —（派生） | — | 请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL |
| response_model | VARCHAR(1024) | 是 | —（派生） | — | 响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL |
| usage_eligible | TINYINT | 是 | —（派生） | — | 这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费 |
| http_status | SMALLINT | 是 | —（派生） | — | 网关可见的 HTTP 响应状态码；未知或开始事件为 NULL |
| terminal_observed | TINYINT | 是 | —（派生） | — | 是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL |
| input_tokens | BIGINT | 是 | —（派生） | — | 输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| output_tokens | BIGINT | 是 | —（派生） | — | 输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| input_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输入 token 总量的来源：reported 或 unknown；开始事件为 NULL，不实现估算 |
| output_tokens_source | VARCHAR(16) | 是 | —（派生） | — | 输出 token 总量的来源：reported 或 unknown；开始事件为 NULL，不实现估算 |
| cached_read_tokens | BIGINT | 是 | —（派生） | — | 输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| cached_write_tokens | BIGINT | 是 | —（派生） | — | 输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reasoning_tokens | BIGINT | 是 | —（派生） | — | 输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| reported_total_tokens | BIGINT | 是 | —（派生） | — | 服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加 |
| statistics_usage_eligible | TINYINT | 否 | —（派生） | — | 按当前质量口径重算的用量资格；不依赖客户身份，不修改原始事件 |
| has_conflict | TINYINT | 否 | —（派生） | — | 日期内请求变体、时间或归属冲突，或命中跨日期持久冲突标记时为 1；汇总 SQL 据此排除 |
| model | STRING | 否 | —（派生） | — | 统计模型维度，优先响应模型、其次请求模型；两者均缺失用空串表示未知 |
| usage_source | STRING | 否 | —（派生） | — | 统计用量来源分组：reported、unknown、missing、mixed；estimated_model 和 estimated_generic 为预留估算分类 |

## usage_daily_mv

**作用：** 日用量异步物化视图；含未知归属，按已结束日期手动刷新。

仅刷新已结束日期。每条 usage_effective 记录为 usage_record_count 贡献 1，只有开始事件或缺失有效用量时不生成分组。model 取 response_model，缺失为 NULL。usage_source 取 input_tokens_source。三个名称按 MAX 带出，未知保持 NULL。公共统计含未知客户。客户/API Key 报表过滤未知归属，服务及供应商按已知 ID 查询。

| 属性 | 说明 |
| --- | --- |
| 类型 | 异步物化视图，手动分区刷新 |
| 写入者 | usage-worker 显式刷新 |
| 读取者 | 日统计查询、usage_monthly_mv |
| 数据粒度 | 北京时间日期加九个统计维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 按 request_date 日分区，按 customer_id、api_key_id、service_id 分 8 桶，保留前 12 个完整北京时间月加当月 |
| 实现状态 | 已实现，生产验收待完成 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_date | DATE | 否 | —（派生） | — | 北京时间请求日期 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 固定部署环境：prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端用户 ID 统计维度；未知保持 NULL，整体统计保留未知用户 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户统计维度；未知保持 NULL，客户报表需过滤未知归属 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商统计维度；未知保持 NULL，已知供应商统计包含客户未知请求 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定 API Key 统计维度；未知保持 NULL，API Key 报表需过滤未知归属 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务统计维度；未知保持 NULL，已知服务统计包含客户未知请求 |
| service_name | VARCHAR(65533) | 是 | —（派生） | — | 分组内服务名称快照；同一服务 ID 名称固定，取 MAX，未知为 NULL |
| customer_name | VARCHAR(65533) | 是 | —（派生） | — | 分组内客户名称快照；同一客户 ID 名称固定，取 MAX，未知为 NULL |
| provider_name | VARCHAR(65533) | 是 | —（派生） | — | 分组内供应商名称快照；同一供应商 ID 名称固定，取 MAX，未知为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入 token 总量之和；无已知贡献保持 NULL，已知零保持 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输出 token 总量之和；无已知贡献保持 NULL，已知零保持 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入加输出 token 总量之和；全部未知保持 NULL，不包含子项重复相加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入中的缓存读取 token 子项之和；无已知贡献保持 NULL，已知零保持 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入中的缓存写入 token 子项之和；无已知贡献保持 NULL，已知零保持 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输出中的推理 token 子项之和；无已知贡献保持 NULL，已知零保持 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的服务单独上报的总 token 数之和；无已知贡献保持 NULL，已知零保持 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 输入中的缓存读取 token 子项非 NULL 的请求数 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 输入中的缓存写入 token 子项非 NULL 的请求数 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 输出中的推理 token 子项非 NULL 的请求数 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 服务单独上报的总 token 数非 NULL 的请求数 |

## usage_monthly_mv

**作用：** 月用量嵌套异步物化视图；直接累加已确认日统计。

按月首和相同九个维度累加日物化视图的指标，当前月累计到昨日。三个名称从日结果按 MAX 带出，全部未知仍为 NULL。

| 属性 | 说明 |
| --- | --- |
| 类型 | 异步物化视图，手动分区刷新 |
| 写入者 | usage-worker 在日成功后刷新 |
| 读取者 | 月统计查询 |
| 数据粒度 | 北京时间月首加九个统计维度 |
| 唯一键 | 无独立唯一键 |
| 分区、分桶及保留 | 按 request_month 自然月分区，按 customer_id、api_key_id、service_id 分 8 桶，随日视图同步过期 |
| 实现状态 | 已实现，生产验收待完成 |
| 定义来源 | [003_usage_summaries.sql](../migrations/doris/metering/003_usage_summaries.sql) |

| 字段 | 类型 | 可空 | 默认值 | 键属性 | 说明 |
| --- | --- | --- | --- | --- | --- |
| request_month | DATE | 否 | —（派生） | — | 统计月对应的 北京时间 自然月首日 |
| cluster_name | VARCHAR(128) | 否 | —（派生） | — | Observer 配置固定的集群名称，业务请求不能覆盖 |
| deployment_environment | VARCHAR(16) | 否 | —（派生） | — | Observer 固定部署环境：prd、stg 或 dev |
| user_id | VARCHAR(512) | 是 | —（派生） | — | 客户端用户 ID 统计维度；未知保持 NULL，整体统计保留未知用户 |
| customer_id | VARCHAR(128) | 是 | —（派生） | — | 客户统计维度；未知保持 NULL，客户报表需过滤未知归属 |
| provider_id | VARCHAR(128) | 是 | —（派生） | — | 供应商统计维度；未知保持 NULL，已知供应商统计包含客户未知请求 |
| api_key_id | VARCHAR(128) | 是 | —（派生） | — | 稳定 API Key 统计维度；未知保持 NULL，API Key 报表需过滤未知归属 |
| service_id | VARCHAR(128) | 是 | —（派生） | — | 服务统计维度；未知保持 NULL，已知服务统计包含客户未知请求 |
| service_name | VARCHAR(65533) | 是 | —（派生） | — | 分组内服务名称快照；同一服务 ID 名称固定，取 MAX，未知为 NULL |
| customer_name | VARCHAR(65533) | 是 | —（派生） | — | 分组内客户名称快照；同一客户 ID 名称固定，取 MAX，未知为 NULL |
| provider_name | VARCHAR(65533) | 是 | —（派生） | — | 分组内供应商名称快照；同一供应商 ID 名称固定，取 MAX，未知为 NULL |
| model | VARCHAR(1024) | 是 | —（派生） | — | 响应模型，缺失为 NULL |
| usage_source | VARCHAR(16) | 是 | —（派生） | — | 响应输入和输出 token 的来源，当前契约为 reported |
| usage_record_count | BIGINT | 否 | —（派生） | — | 参与汇总的有效响应记录数 |
| input_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入 token 总量之和；无已知贡献保持 NULL，已知零保持 0 |
| output_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输出 token 总量之和；无已知贡献保持 NULL，已知零保持 0 |
| total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入加输出 token 总量之和；全部未知保持 NULL，不包含子项重复相加 |
| cached_read_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入中的缓存读取 token 子项之和；无已知贡献保持 NULL，已知零保持 0 |
| cached_write_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输入中的缓存写入 token 子项之和；无已知贡献保持 NULL，已知零保持 0 |
| reasoning_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的输出中的推理 token 子项之和；无已知贡献保持 NULL，已知零保持 0 |
| reported_total_tokens | DECIMAL(38,0) | 是 | —（派生） | — | 有效统计候选的服务单独上报的总 token 数之和；无已知贡献保持 NULL，已知零保持 0 |
| cached_read_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 输入中的缓存读取 token 子项非 NULL 的请求数 |
| cached_write_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 输入中的缓存写入 token 子项非 NULL 的请求数 |
| reasoning_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 输出中的推理 token 子项非 NULL 的请求数 |
| reported_total_known_requests | BIGINT | 否 | —（派生） | — | 该分组有效统计候选中 服务单独上报的总 token 数非 NULL 的请求数 |

## 初始化与文档再生成

新库按 001_init.sql → 002_consumer_coordination.sql → 003_usage_summaries.sql → 004_observer_direct.sql 初始化，直接创建当前结构。

存量库按已有结构选择升级脚本。执行前将 SQL 渲染到目标库，具体顺序和核验步骤见[数据库初始化](../deploy/doris/README.md)。

- 启用 Observer 直写时，执行 [004_observer_direct.sql](../migrations/doris/upgrades/004_observer_direct.sql)，确认 Observer 来源列已添加且 Kafka 坐标允许 NULL。
- 更新有效用量视图和日/月汇总时，先暂停 usage-worker，等待在途刷新结束并处理未决任务。依次执行 [005_usage_effective.sql](../migrations/doris/upgrades/005_usage_effective.sql) 和 [006_usage_summaries.sql](../migrations/doris/upgrades/006_usage_summaries.sql)。006 重建日/月物化视图并清空刷新覆盖状态，原始事件、通知和刷新审计继续保留。新版 Worker 从在线原始分区重算汇总。
- 启用请求正文字段采集时，执行 [007_request_body_column.sql](../migrations/doris/upgrades/007_request_body_column.sql)，确认列变更完成后执行 [008_request_body_event_details.sql](../migrations/doris/upgrades/008_request_body_event_details.sql)。

修改字段或注释后，在隔离空库执行全部初始化脚本，再读取该库元数据生成文档：

```sh
python3 scripts/doris_schema.py document --database metering_schema_test > docs/doris-database-schema.md
make test
```

文档生成只读取元数据，要求目标库与初始化 SQL 的对象清单、列顺序和注释一致，并校验实体表字段的类型与可空性。字段字典保留 SQL COMMENT 原文，对象职责、查询口径和保留策略在生成器中维护。

相关说明：[数据库初始化](../deploy/doris/README.md)、[Kafka 事件字段](kafka-event-integration-guide.md)、[日/月汇总口径](spec/daily-monthly-summary-design.md)、[协调与恢复协议](doris-summary-coordination.md)。
