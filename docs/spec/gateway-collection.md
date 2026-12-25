# 网关采集规格

采集功能已实现。部署步骤见[组件运行说明](../collection-components.md)，代码入口见[实现计划](plan/gateway-collection.md)。验收时要分别检查配置的资源上限和生产环境实测的 RSS。

## 1. 范围与技术决策

**业务转发优先。** 请求经 Istio 网关直接到达模型服务。采集失败时允许漏采，网关必须继续转发，不能拒绝、终止或无限期暂停业务请求。

Wasm 在资源限额内将响应分片发送给 Observer。Observer 解析数据、生成事件并先写入本地 SQLite。随后可异步直写 Doris，也可通过 Kafka 交给 Consumer。Consumer 确认数据在 Doris 中可查后才提交 offset。

如果插件加载失败，ECDS 提供默认的透传配置。验收时需要模拟加载失败并验证请求实际到达上游。只检查 `fail_open: true` 无法证明这一点。

支持 OpenAI 兼容的 Chat Completions JSON 和 SSE 响应。请求与响应的处理规则如下。

- **响应**中的 `usage` 由模型服务提供。网关默认不添加 `include_usage`，始终保留客户端显式值。缺失的响应值保持 `null/unknown`，不估算也不补零。
- **可选注入** 仅显式开启 `inject_stream_usage_enabled` 时，Wasm 可为流式聊天请求暂缓转发、解析并补入缺失的 `stream_options.include_usage: true`，保留客户端显式值。正文上限 512 KiB，Pod 独立缓冲预算 128 MiB，首片起最多等待 500 ms。超限、超时或失败时放行原正文。
- **请求正文**默认不读取，即使上下文达到 1M token，也不会为采集复制请求正文。显式开启采集后，采集逻辑只能在限额内分片发送，不能解析、校验、完整缓冲或改写正文。输入估算只写入开始事件。
- **请求大小**由网关原有的业务配置限制。32 MiB 是透传测试使用的边界值。

Wasm 保留请求头元数据、状态及时间事实，request_model 由 Observer 从已采集请求正文提取，仅写开始事件，关闭采集或未知为 null；response_model 仍来自响应。

只观察入口服务的最终响应，不推算内部调用或隐藏重试消耗的 token。完整请求和响应正文只临时处理，密钥不进入事件、持久化或日志。显式配置的请求字段可随开始事件写入 Kafka 或 Doris，见[请求采集规格](request-collection.md)。

## 2. 架构与接入契约

```mermaid
flowchart LR
    C[调用方] --> G[Istio 网关]
    G --> M[模型服务]
    G -. 响应分片及时间事实 .-> O[Observer]
    O --> Q[SQLite 待发队列]
    Q --> D[Doris]
    Q --> K[Kafka]
    K --> S[Consumer]
    S --> D[Doris]
```

### 2.1 路由、归属与过滤器顺序

过滤器依次为 ext_authz、采集 Wasm、可选的限流 Wasm 和 router。

Host 从入口 authority 规范化，只接受合法 ASCII DNS 域名，不使用转发头。临时 token 按 `api_key_header` 有序候选提取，`Authorization` 去掉 Bearer 前缀，其他头使用原值，最多 4096 字节。Observer 根据 cluster_name、deployment_environment、Host 查询服务和供应商，根据 token 查询客户，并独立将 token 的 SHA-256 小写十六进制摘要写入 api_key_id。无有效 token 时该字段为 null。归属查询独立、有界，结果冻结为两类事件的相同 ID、名称及版本快照，不回写历史事件。归属未知保留 identity_invalid 诊断，不单独否决有效 usage。

### 2.2 请求标识及时间

observation_id 由 Observer 在有效 Start 后生成规范 UUIDv4，事件 ID 为其加 :start/:usage。它是 Kafka key、去重和请求计数依据。

logical_request_id 按配置的顺序从候选请求头中提取，x_request_id 单独保留网关可见值；两者缺失时为 null，不能代替 observation_id。

user_id、User-Agent 及白名单头按既有有界校验冻结。插件不注入、删除或覆盖业务响应计量头。

内部 capture_id 只用于共享传输内关联，新观察严格递增且关闭后不复用；不是逻辑请求 ID，不进入事件或持久化。request_started_at_ms 来自请求头回调；响应 observed_elapsed_us 来自网关原始回调，不使用 Observer 到达时间计算 TTFT/TPOT。

### 2.3 入口采集过滤强制约束

配置采用严格 JSON，拒绝未知旧字段。Host 名单、规则和元数据上限沿用 Schema。配置无效、SharedData 不可用或额度不足时停用/跳过采集，业务继续。任何运行时失败均不重发模型请求，也不重传采集记录。

## 3. WASM → Observer 协议

Wasm 与 Observer 通过共享双向 gRPC 传输，升级时配套发布。Kafka 和 Doris 事件的 schema_version 为 1。

### 3.1 Protobuf 定义

[观察协议定义](../../api/observation/v1/observation.proto)维护字段号、保留字段和服务签名。

### 3.2 消息顺序、ACK 与缺片

批次累计确认表示连续批次已被 Observer 的有界接收队列接管，允许 Wasm 归还传输额度；不代表解析完成或 Kafka 持久化。普通响应分片不再逐观察回 ACK；接纳、结束和异常才返回 Capture ACK。

接收队列同时受实例级 receive_queue_batches（默认 4096）与 receive_queue_bytes（默认 128 MiB）限制，每共享传输最多排队 128 批。

字节预留包含 protobuf 对象及载荷的保守开销，处理完成或关闭时归还，队列满立即关闭采集传输。解析、身份冻结、最终事件处理和 Producer 由串行处理端执行，原始分片时间不受队列等待影响。


每 Worker 默认 4 条长期双向 gRPC 流。各流批次序号从 1 连续递增；单批最多 32 KiB、128 个 CaptureFrame，tick 每 10 ms 刷新未满批。

每个 capture 的帧序号从 1 连续递增：Start、ResponseHeaders、RESPONSE BodyChunk、End。请求正文默认不传输；显式开启 request_body_capture_enabled 时允许 REQUEST BodyChunk，独立停止该方向不会取消响应观察。

响应片段最多 16 KiB；只有原回调最后一个分片带 EOS，拆片保留相同原回调时间。

ObservationAckBatch 的 `accepted_batch_seq` 是按上述接管语义累计确认的最高批次序号，Wasm 据此释放已确认批次的逻辑额度。CaptureAck 返回 UUID 和该观察已处理帧序号；close_stream 仅关闭该观察，不关闭共享 gRPC。

Observer 按递增 capture_id 的高水位忽略已关闭观察的迟到片段，无长期 tombstone 表。

Cancel 是独立控制帧，不声称业务 End 或 EOS。单条采集的解析/序号/超限错误定稿该观察，其他观察继续；批次协议错误或连接故障影响该传输中的观察。ACK 超过 2 秒关闭受影响传输，100 ms 后允许重新建立，不重传旧观察。

Wasm 默认 30 分钟、最长 1 小时，Observer 内部固定 1 小时加 5 秒。有效 End 先保存，迟到 ACK 写失败不丢弃已见终态。

## 4. Wasm 采集行为与额度

请求、响应回调直接 Continue。默认只记录请求正文长度和 EOS，显式开启后按最多 16 KiB 单片旁路，响应也按此上限读取。插件不保留每个请求的响应尾部。模型服务决定是否返回 usage，缺失时记为 null/unknown 和 missing_usage。慢上传的前缀立即转发。

`metrics_enabled` 默认 false，与采集数据和额度独立。开启时，计数器在事件发生时更新，三个资源 Gauge 每秒汇总，加载及清理时同步最终值。Observer/Consumer 指标及原回调时间不受此开关影响。

### 4.4 流控、内存与释放

Pod 级总额度同时限制观察数、待发及未确认载荷、记录数。额度不足立即跳过采集。未发送批次计入额度，累计 ACK 后释放。稳定 `vm_id` 下每个 Pod 只安装一个采集实例。配置额度不一致时停用新实例的采集，调整额度须重启 Pod。

| 字段 | 类型 | 默认值 |
| --- | --- | --- |
| chunk_bytes | 整数 | 16384 |
| response_body_max_bytes | 整数 | 8388608 |
| ack_timeout_ms | 整数 | 2000 |
| end_ack_timeout_ms | 整数 | 2000 |
| observation_max_ms | 整数 | 1800000 |
| tick_ms | 整数 | 10 |
| metadata_max_bytes | 整数 | 6144 |
| ack_max_bytes | 整数 | 32768 |
| pod_max_observations | 整数 | 131072 |
| pod_inflight_bytes | 整数 | 268435456 |
| pod_inflight_messages | 整数 | 524288 |
| transport_streams_per_worker | 整数 | 4 |
| transport_batch_max_bytes | 整数 | 32768 |
| transport_batch_max_frames | 整数 | 128 |

默认总量为 131072 个观察、256 MiB 载荷、524288 条记录。它们不随 Worker 数或发布代数成倍增大。发布中须控制同时存活代数，旧新 Wasm 代码可能拥有独立 VM 状态，不能仅凭逻辑额度宣称 RSS 达标。

采集时长只通过 Wasm 的 observation_max_ms 设置，省略时及模板默认均为 1800000 ms（30 分钟），显式配置允许范围 1–3600000 ms（最多 1 小时），0 和 null 不合法。从请求头进入开始计时，包含请求上传、上游等待及流式响应。正常结束立即清理；到期只停止该观察，业务继续透传。

ACK 和结束确认超时仍分别受 2000 ms 上限约束，不随采集时长增加。

额外 RSS 上限是每 Pod 2048 MiB，包含 Wasm heap、Envoy native 缓冲、HTTP/2 和元数据。256 MiB 载荷额度不是 RSS 硬上限。VM/Envoy 故障和代码替换可能保留 native 状态，释放与 RSS 需在目标镜像验证。

## 5. Observer 解析及一次定稿

Observer 对每个接纳的观察只定稿一次。正常 End/Cancel 或连接故障清理观察，未收到终态的兜底清理期限为接纳 Start 后 1 小时加 5 秒。`max_observation_ms` 已从 Observer 配置移除。解析额度耗尽只取消采集。

配置默认值为 `parser_budget_bytes` 10 GiB（最大 64 GiB）、`max_active_observations` 1048576（也是最大值）、`max_connections` 1024（最大 4096）。

### 5.2 解析规则

Observer 支持 `application/json` 和 `text/event-stream`，要求 `Content-Encoding` 为 `identity` 或为空。单个 JSON 最大 1 MiB，单个 SSE 事件最大 256 KiB，每次观察累计最多采集 8 MiB 响应。这些限制不影响请求输入的上下文长度。

解析 SSE 时，在 `[DONE]` 之前查找最后一个满足 `choices=[]` 且 `usage` 为对象的事件。读取其中的用量，缺失字段保留 `null/unknown`。

| 异常情况 | 记录方式 |
| --- | --- |
| 已收到网关 End 和响应正文结束标记，但缺少 `[DONE]` | 保留已取得的用量，设置 `observation_status=partial`、`business_outcome=stream_incomplete`，记录 `protocol_incomplete` |
| 旁路断开或观察超时，且未收到网关 End | 设置 `business_outcome=unknown`，记录 `missing_end` 和具体原因 |

request_model 仅在开始事件中由 Observer 复用请求正文解析提取；response_model 及计时来自响应。响应解析不运行 tokenizer，也不以客户端请求值代替上游 reported usage；可选请求体的 tokenizer 由独立工作池执行，只写开始事件的 usage.input_tokens，来源为 estimated/unknown。

完整 End 与两个方向 EOS 用于判断业务完成；默认请求方向仅校验 End 的事实；启用请求体采集时另外校验请求分片与完整性。

### 5.3 字段归一化

usage 六类 token 的 value/source、raw_usage_json 安全白名单、资格及冲突逻辑保持当前 Kafka/Doris 契约。reported 数值必须非负整数，0 是有效值；缺失与 0 不等价。identity_invalid 是归属诊断，其他完整性异常按资格规则处理。

## 6. Kafka 事件与发送

当前 Kafka 事件、Wasm 配置和观察流均使用 `schema_version=1`。请求标识按本规格定义，事件字段见[事件 Schema](../../api/events/v1/metering-event.schema.json)。

### 6.1 事件格式

正式固定字段集见 [事件 Schema](../../api/events/v1/metering-event.schema.json)，字节/状态/来源/关联校验由[离线校验器](../../scripts/validate_collection_contracts.py)补充。下游应用接入步骤、全部事件字段说明及 Go/Java 消费示例见 [Kafka 计量事件应用接入指南](../kafka-event-integration-guide.md)。

生产 Topic 约定为 `llm-metering-events`，key 为 observation_id 的 UTF-8；初始 24 分区、3 副本、`min.insync.replicas=2`、保留 72 小时、`cleanup.policy=delete`。

`kafka.topic` 接受合法 Kafka 名称（1–249 个 ASCII 字母、数字、点、下划线或短横线，排除 `.` / `..`），Observer 与 Consumer 必须配置一致；本地 Kubernetes 用例使用独立测试 topic，不与 Compose Consumer 共享数据。

分区数属压测初值；同一部署周期不在线改分区数，变更需停采、排空在途后切换。Kafka 只接收定稿事件，完整正文和传输片段不进入 topic。

两类事件自带请求开始时间与身份快照，缺少 start 也能解释合并结果；缺少结果时，已入队的 start 只表示曾收到请求。模型等后续才知道的字段允许在不同事件类型之间不同，不属于同 ID 内容冲突。

完整样例见[合成事件](../../testdata/collection/README.md)和[结果事件示例](../kafka-event-integration-guide.md#3-完整的结果事件示例)。

两类事件使用相同固定字段集；`x_request_id` 在同一请求的开始与结果事件中相同，无法取得时显式为 null。关闭请求体采集时 start 的 `usage=null`、`usage_status=not_applicable`；开启时仅 input_tokens 可以是 estimated，其余子项为 null/unknown，状态为 partial 或 unknown。

start 始终 `usage_eligible=false`、`raw_usage_json="{}"`，结束时间为 null、`terminal_observed=false`。

请求事件等待冻结归属和输入计数后只发一次，可晚于响应结果事件到达。结果事件同时保存用量、`terminal_observed` 和可取得的结束时间；未收到有效 End 时结束时间为 null，不填零或虚构完成状态。

未获得模型、HTTP 状态等字段显式写 null；结果事件的 observation_status 反映采集完整性，不能因 HTTP 200 强行标 complete。

事件使用规范 JSON 编码。相同规范内容重放时摘要相同，Kafka 坐标和入库时间不影响摘要。编码和冲突核验见[实现计划](plan/gateway-collection.md#事件编码投递与冲突恢复)。

模型长度扩大后，两个模型字段在 JSON 转义情况下最多占约 12 KiB；单事件最大 **32 KiB**（按序列化后字节计），Observer 和 Consumer 使用同一上限，独立于 gRPC 单帧 32 KiB 限制；超限在发送前丢弃并计数。`anomaly_codes` 去重排序，最多 32 个固定枚举；不放异常堆栈、正文和密钥。v1 封闭枚举为 invalid_model、identity_invalid、invalid_usage、usage_conflict、missing_usage、missing_end、protocol_error、protocol_incomplete、unsupported_encoding、unsupported_content_type、parse_limit、transport_lost、observation_timeout、clock_anomaly。

### 6.2 待发队列与投递

Observer 先将定稿事件提交到副本独占的 SQLite 持久队列。Kafka 模式在 broker 确认后回收，Doris 直写在批次回执可见后回收。ACK 只确认采集通道接收状态。事件可以独立投递或重放，且使用原 ID 和内容。详见[直写及队列恢复](../collection-components.md#observer-直写-doris)。

## 7. Apache Doris 表结构与查询

### 7.1 存储与字段

完整可执行 DDL 见 [Doris migration](../../migrations/doris/metering/001_init.sql)。Consumer 校验规范事件后，一次解析并写入类型化列；`event_json` 只供冲突核验，不保存正文。

`event_id` 是事件级逻辑键，`observation_id` 是请求级逻辑键；每笔请求最多有 `request_started` 与 `usage_observed` 两个事件，本地拒绝也遵循这一规则。

`events_raw` 使用 Doris Unique Key `(request_date, observation_id, event_id, payload_hash)`。

相同键的重放由 Merge-on-Write 合并；不同 `payload_hash` 保留为不同变体，查询可立即看到。分布键为 `observation_id`，请求日期由 `request_started_at_ms` 换算成北京时间日期。

只凭 UUIDv4 检索时不能从 ID 推导日期，必须覆盖全部在线分区。Doris 的 Unique Key 是写入幂等边界，不能省略摘要列，否则不同内容会被覆盖。[Unique Key 模型](https://doris.apache.org/docs/4.x/table-design/data-model/unique/)

| 字段组 | Doris 类型与规则 | 说明 |
| --- | --- | --- |
| 请求日期和 ID | DATE、VARCHAR(36/42) | 日期按北京时间；事件 ID 由请求 ID 加 :start / :usage 后缀组成 |
| 内容与身份摘要 | CHAR(64) | Consumer 对规范事件和稳定身份快照分别计算 SHA-256 |
| 身份/模型/诊断 | VARCHAR、STRING、ARRAY<VARCHAR> | 原事件 null 写 SQL NULL；模型最多 1024 UTF-8 字节 |
| token 和时间 | BIGINT、DATETIME(3) | 毫秒时间戳保留 BIGINT；数据库写入和 Kafka 记录时间用北京时间 DATETIME(3) |
| 状态 | TINYINT、VARCHAR | 0 与 NULL 含义不同；布尔值在 SQL 列中用 0/1 |
| Kafka 坐标 | VARCHAR、INT、BIGINT | 重放后同一键可能保留任一次写入的坐标 |

`identity_hash` 对固定元组 `[service_id, provider_id, api_key_id, customer_id, identity_status, config_version, gateway_instance_id, adapter_id, x_request_id, logical_request_id, cluster_name, deployment_environment, mapping_status, mapping_version, customer_mapping_status, customer_mapping_version]` 规范 JSON 编码后取 SHA-256。

null 保留，路由和模型不是独立身份字段；mapping_version 绑定规范 Host，版本不含原始密钥。Consumer 证据、巡检及 SQL 投影使用同一顺序。

001 与 003 直接定义当前请求诊断及统计投影，按唯一契约比较类型化身份字段；旧开发结构需在隔离空库重新初始化，不提供旧格式/hash 兼容。

事件表按北京时间请求日期每日分区，拒收诊断表按 Kafka 记录北京时间日期每日分区，均保留前 12 个完整自然月加当月。Doris 预建当天及未来两日分区，usage-worker 按月首清理；各 FE 须持久开启动态分区。

Consumer 拒收窗口外历史事件，也不把过滤行视为成功。日/月统计采用嵌套物化视图并使用相同自然月窗口，见[日/月汇总设计](daily-monthly-summary-design.md)。

`request_conflict_ids` 长期保留冲突 UUIDv4，避免较早证据过期后较晚变体恢复有效；UUIDv4 不得重用。

单 FE/BE 的 schema 仅供开发验证；生产需要确定副本数、BE 分桶数、分区数和容量。Doris 在分区和分桶间管理数据，跨日期或身份的冲突判断必须覆盖同一 `observation_id` 的全部在线变体。

`requests` 是逻辑视图，并不预聚合；大规模查询的计划和延迟须在目标 Doris 集群验证。

### 7.2 事件与请求视图

迁移创建 `event_conflicts`、`event_details`、`requests`、`usage_effective` 和 `request_statistics` 五个逻辑视图。

`event_conflicts` 按请求 ID 和事件 ID 跨在线日期诊断内容冲突；`event_details` 直接从原表排除这些事件冲突并投影业务字段。`requests.has_conflict` 还检查多开始/结果变体、开始时间/日期、身份与名称快照及持久冲突标记。

`request_statistics` 提供按日期组织的请求诊断，日汇总直接读取 usage_effective。普通视图不存储副本，查询成本来自原表扫描、聚合和关联。

`requests` 一行代表一个已记录请求，不能直接对事件表 `COUNT(*)` 当调用量。有开始事件而没有结果事件时，`usage_status=not_observed`，token 为 NULL，不意味着零用量。

`usage_effective` 只用于当前有效用量核验；未知、部分、冲突与未观察到的状态仍需分别展示。

相同请求的不同内容保留为冲突证据。在线变体共存时立即隔离，持久冲突标记在较早证据过期后仍阻止该请求重新进入有效用量。无法及时保存冲突标记时暂停对外有效用量查询并报警。

### 7.3 查询样例

以下 `?` 由 MySQL 协议客户端的预处理语句绑定。查询服务必须注入经过认证的客户 ID，不能接受客户端指定租户。对外查询还须排除 `has_conflict=1`；先收集同一请求的所有变体、判断冲突，再做客户和模型筛选。

~~~sql
-- 按 UUIDv4 查询，覆盖全部在线分区。
SELECT * FROM metering.requests WHERE observation_id = ?;

-- 客户精查。第二个参数为自然月在线窗口的 Unix 毫秒下界。
SELECT r.observation_id, r.x_request_id, r.request_started_at_ms,
       r.service_id, r.response_model, r.usage_status,
       r.observation_status, r.input_tokens, r.output_tokens,
       r.terminal_observed, r.request_finished_at_ms, r.business_outcome
FROM metering.requests r
WHERE r.observation_id = ?
  AND r.request_started_at_ms >= ?
  AND r.has_conflict = 0
  AND r.customer_id = ?;

-- X-Request-Id 只是辅助关联，必须限制租户及时间，可能返回多行。
SELECT r.observation_id, r.request_started_at_ms, r.usage_status
FROM metering.requests r
WHERE r.request_date BETWEEN ? AND ?
  AND r.request_started_at_ms >= ? AND r.request_started_at_ms < ?
  AND r.x_request_id = ? AND r.customer_id = ? AND r.has_conflict = 0
ORDER BY r.request_started_at_ms, r.observation_id LIMIT 100;

-- 运维核验同一事件的变体。
SELECT event_id, payload_hash, event_json
FROM metering.events_raw
WHERE observation_id = ?
ORDER BY event_id, payload_hash;

-- 合成事件核验：重放不增加有效用量。
SELECT COUNT(*) AS eligible_requests,
       SUM(CAST(input_tokens AS DECIMAL(38, 0))) AS input_tokens,
       SUM(CAST(output_tokens AS DECIMAL(38, 0))) AS output_tokens
FROM metering.usage_effective
WHERE request_date = ? AND customer_id = ?;
~~~

仅凭 `X-Request-Id` 的辅助检索允许零到多条结果。客户接口先校验 UUIDv4 格式，再校验在线时间和认证主体；其他客户 ID 与不存在的 ID 返回相同未找到响应。查询结果应显示用量状态、token 的 NULL/有效值和数据水位；暂未查到不能推断为零消耗。数据库账号不直接交给客户。

日均约 1 亿事件、一年约 365 亿事件时，按请求聚合、跨分区冲突判断和客户筛选可能很贵。验收需测单 ID 精查和单客户 1 小时/24 小时分页，在 10 并发、100 行结果下 P95 ≤3 秒，并用 EXPLAIN 核对分区与扫描量。

如不达标，增加经过冲突回查的检索结构或预聚合，并单独验收；不能跳过冲突隔离换性能。

## 8. Consumer 落库与异常事件

Kafka 模式按分区连续提交 offset。原始或拒收记录、冲突标记、日期通知及批次回执确认可见后才提交。未知版本暂停分区，已支持版本的永久非法消息只保存故障诊断。冻结、重试、再均衡和断点恢复见[组件运行说明](../collection-components.md#consumer-恢复与统计边界)。

## 9. 配置与部署

### 9.1 插件配置

```json
{
  "schema_version": 1,
  "enabled": false,
  "config_version": "collection-v1",
  "observer_cluster": "outbound|9090||llm-token-stats-observer.metering.svc.cluster.local",
  "routes": [
    {
      "route_name": "*",
      "enabled": true,
      "methods": [
        "POST"
      ],
      "paths": [
        "/v1/chat/completions"
      ],
      "adapter_id": "chat_completions_v1"
    }
  ],
  "chunk_bytes": 16384,
  "response_body_max_bytes": 8388608,
  "ack_timeout_ms": 2000,
  "end_ack_timeout_ms": 2000,
  "observation_max_ms": 1800000,
  "tick_ms": 10,
  "metadata_max_bytes": 6144,
  "ack_max_bytes": 32768,
  "accepted_request_hosts": [
    "model.example.invalid",
    "*.example.invalid"
  ],
  "logical_request_id_headers": [
    "x-client-request-id",
    "request_id"
  ],
  "user_id_header": [
    "user-id"
  ],
  "extra_request_headers": [],
  "pod_max_observations": 131072,
  "pod_inflight_bytes": 268435456,
  "pod_inflight_messages": 524288,
  "transport_streams_per_worker": 4,
  "transport_batch_max_bytes": 32768,
  "transport_batch_max_frames": 128,
  "metrics_enabled": false,
  "inject_stream_usage_enabled": false,
  "request_body_capture_enabled": false,
  "api_key_header": [
    "Authorization"
  ]
}
```

`api_key_header` 为有序请求头名称数组，最多 8 个，头名按 HTTP token 校验（1–128 字节），不区分大小写且不得重复。缺失、`null` 或 `[]` 均不提取 API key，视为客户端未传；字符串和空头名非法。发行包显式配置 `["x-sfe-api-key", "Authorization"]`，通用采集示例使用 `["Authorization"]`；升级自定义配置时，需显式添加该字段才能保留原有提取行为。

例如配置 `["x-api-key", "Authorization"]` 时，依次选择首个合法候选。缺失、重复或非法值跳过并尝试下一个；`Authorization` 只接受 Bearer（方案名不区分大小写，允许多个分隔空格），剥离前缀后取 token。其他头直接取原值，不 trim、不去 Bearer。

所有 token 要求 1–4096 字节、可见 ASCII 且不含逗号或空白；不截断。无合法值时沿用未传 API key 的处理，不新增业务拒绝。两个插件应配置相同候选和顺序，以保证采集、并发及 Token 配额使用同一密钥。配置非法时沿用插件配置故障放行。

`user_id_header` 按顺序列出用户身份的候选请求头。省略时默认为 `["user-id"]`，显式设置 `[]` 可关闭提取，`null` 为非法配置。发行包为两个插件都设置了 `["x-sfe-user-id"]`。自定义配置时，限流 Wasm 顶层的同名字段必须与采集插件保持相同的候选头和顺序。

1. **检查头名**。最多 8 个，必须符合 HTTP token 格式。忽略大小写后不能重复，也不能包含 Authorization、Cookie、x-api-key 等敏感头。
2. **依次检查头值**。选择第一个只出现一次且合法的值。值必须是合法 UTF-8，最多 512 字节，不能为空、全为空白或包含 Tab 以外的控制字符。保留原值，不裁剪空白。
3. **处理缺失和异常**。跳过重复或非法的候选头。没有可用值时，用户身份记为缺失。宿主读取请求头发生异常时，不生成扣费身份，业务继续转发。
4. **复用选定的身份**。采集元数据和配额扣费使用同一个用户。元数据超出预算时省略该字段，不改选其他用户。

当前旧 request/rewrite、callback_max、per-stream/root 预算字段已删除，严格拒绝旧配置。部署 YAML 使用 block YAML，不嵌套整段 JSON 字符串。

### 9.2 Observer 和 Consumer 配置契约

生产样例以 configs/observer.production.example.json、configs/consumer.production.example.json 为准；Observer 使用 max_active_observations 表示观察数，与共享 gRPC 流数区分。配置严格校验。

Consumer 和 Kafka/Doris 事件契约、DSN 唯一凭据来源、提交及重放逻辑不变。

### 9.3 EnvoyFilter 和服务发现

默认名称 llm-token-stats-envoyfilter-wasm，源码渲染保留代理命名空间匹配，离线包依赖工作负载选择器。两种发布路径与核验步骤见[部署说明](../deployment.md)。

远程 Wasm 保留 SHA-256、ECDS 透明兜底及 nack_on_code_cache_miss，模板不能原样用于生产；配套更新两端后验证配置实际激活和故障透传。

## 10. 指标、故障及上线

active_streams 历史 Wasm 指标名现在表示观察数，inflight_bytes/messages 表示待发及未确认的逻辑载荷/记录。Observer 暴露 active_observations、parser_reserved_bytes、定稿、ACK 失败和 Producer 结果。

日志只含固定原因及非敏感状态，不含正文、凭据或 capture_id 高基数标签。

资源不足、Observer 中断、ACK 超时、解析超限、Kafka/Doris 不可用都不阻塞业务。采集完整性和业务 200 必须分别检查。上游缺 usage 应产生完整终态、null 用量及 missing_usage；采集损失必须通过缺行、transport_lost、missing_end 等独立归因。

## 11. 容量与验收

执行入口为 [回归与容量工具](../testing-guide.md#性能与压力测试)。按用户最新确认的容量目标：单 Pod 开环 200 QPS、60 秒 SSE（约 12000 活跃流），预热 60 秒、稳定 300 秒、排空后对账。输入分布为 20% 1M、50% 200K、20% 500K、10% 100K，按实际字节生成合成正文并记录；token 数以独立 tokenizer 核验为证，不以字节数直接替代。对照不安装/启用插件，采样 Envoy RSS 峰值、平台期、排空值、CPU、业务错误和采集异常，额外 RSS <=2048 MiB。可控服务始终返回 usage 时必须 100% 采集并最终 Doris 可见；上游主动省略 usage 单独验证为 null。

本地用例和目标环境的隔离边界见[构建、部署与验证](plan/gateway-collection.md#构建部署与验证)。

## 请求性能时间事实

Wasm 在响应正文回调入口采集 `BodyChunk.observed_elapsed_us`，同一次回调拆片共用该时间。Observer 解析有效生成内容，仅在结果事件增加 `response_streaming`、`first_output_elapsed_us`、`last_output_elapsed_us`；开始事件均为 null。

时间缺失或倒退只降级相应时间字段，不改变 usage 接纳。Consumer 按原值写入 Doris，明细视图计算 TTFT/TPOT；性能与用量链路不使用请求估算，也不保存逐片段时间列表。

详细口径、NULL 条件及查询示例见[请求性能指标](request-performance.md)。

## 流式请求用量注入

仅显式开启 `inject_stream_usage_enabled` 时，Wasm 可为流式聊天请求暂缓转发、解析并补入缺失的 `stream_options.include_usage: true`，保留客户端显式值。正文上限 512 KiB，Pod 独立缓冲预算 128 MiB，首片起最多等待 500 ms。超限、超时或失败时放行原正文。

该选项默认关闭，独立于 `request_body_capture_enabled`。仅处理命中采集规则的未压缩 `POST /v1/chat/completions` JSON 请求，要求 `stream` 为布尔值 `true`。`stream_options` 缺失或为 `null` 时创建对象。双开时旁路采集客户端原始正文。候选请求会移除 `Content-Length`，即使最终没有注入，HTTP/1.1 上游也可能收到分块传输。启用前请确认上游兼容该选项和分块传输。

分片请求从首个正文回调开始计时，每个暂停请求预留 512 KiB。Pod 最多同时为 256 个请求预留额度。500 ms 到期后由下一次定时回调恢复转发。128 MiB 只约束分片缓冲预留量，进程 RSS 还包括 Envoy 和 Wasm 的其他开销。请求是否为流式要在正文完整后才能判断，因此非流式分片请求也可能短暂等待。

## 请求体输入 token 采集

`request_body_capture_enabled` 默认 false。Observer 使用 o200k_base / text_tools_v1，只记录到 request_started 的 usage.input_tokens，成功为 estimated，失败为 null/unknown；usage_observed 仍只接受 reported/unknown，不使用请求估算补齐。

Consumer 原值写入现有 Doris token 列，统计视图只使用响应事件。配置、顺序及上线步骤见[请求输入 token 估算](request-collection.md)。

## 网关本地拒绝事件

Auth 和 Rate Limiter 只在策略明确拒绝且宿主成功接收本地响应后调用 `ObservationService.ReportRejection`。请求结束时间取本地响应提交时间，不保证客户端收到响应。上游返回的同码响应仍走普通采集。鉴权服务自身的非 200、限流超时、放行、无效决策、发送本地响应失败均不生成拒绝事件。

两个插件复用 Observer 的 HTTP/2 集群，通过有超时的异步 HTTP 调用发送一元 gRPC 消息。每个插件每个 Worker 最多 32 个在途调用，超时 200 ms。超限和失败丢弃，不重试，不等待响应。网关丢弃计数为 `gateway_rejections_dropped`。Observer 校验后提交至现有有界队列，复用 SQLite 和 Doris 直写或 Kafka 链路。ACK 只表示已提交给本地输出组件，队列满或存储故障仍可能漏采。

Observer 收到一次拒绝上报后，使用相同的 `observation_id` 和请求开始时间生成 `request_started`（`:start`）和 `usage_observed`（`:usage`）。请求行的 `http_status` 为 NULL，`usage_status=not_applicable`。拒绝信息仅写入响应行的 `http_status`，包括认证 401/403、Token 配额 400/429 和并发策略配置的拒绝状态码。沿用既有时间、服务、网关实例和请求关联信息，不上报拒绝阶段、原因、请求路径、HTTP 方法、凭据、用户身份或正文。无服务端用量时 Token 为 NULL，`usage_status=unknown`、`usage_eligible=false`，不扣减配额。仅凭状态码无法区分网关和模型服务返回的同码响应。

独立 Envoy Chart 默认打开 `observer.rejection_events_enabled`，关闭时两个插件都不设置 `rejection_observer_cluster`。此开关不会打开认证。Istio 默认不配置旁路。需要时在 Auth 配置中设置 `rejection_observer_cluster`，并给限流清单渲染器传入 `--rejection-observer-cluster 'outbound|9090||llm-token-stats-observer.metering.svc.cluster.local'`，两处均替换为实际集群。通过 scripts/package_distribution.py 打包时可用 `--mode istio --istio-rejection-events` 自动配置限流上报目标。限流渲染器同时把优先级调为 -5。手工部署也须核实顺序为 Auth（-10）、限流（-5）、采集（0），防止同一拒绝又被普通采集记录。未启用时保留原顺序。

无需修改 Doris 表、视图或 Consumer。先升级 Observer，再升级网关。下例统计所有来源的 401 响应。

```sql
SELECT COUNT(*) AS requests
FROM metering.event_details
WHERE event_type = 'usage_observed' AND http_status = 401
  AND request_date = CURRENT_DATE();
```
