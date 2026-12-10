# 端到端测试用例清单

## Kubernetes 采集端到端测试

统一入口为 `make k8s-test`，使用隔离的 kind/Istio 环境。可通过 `python3 scripts/k8s_collection.py test --list-tests` 列出 Go 顶层用例和 4 个专项组。用 `make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestCollectionEndToEnd'` 运行单个 Go 顶层用例及其全部子用例。通过 `K8S_TEST_ARGS` 传入 `--group integration` 可运行全部 Go 用例，传入 `--group deployment` 或 `--group ecds` 可运行对应专项。不传筛选参数时执行采集全量测试。显式指定 `--group coexistence` 可执行双插件共存，验证两个网关副本的过滤器顺序、本地 429 采集、依赖停机与恢复。追加 `--rate-limiter-upgrade-image` 验证旧镜像和 Redis PVC 的原地升级。并发限流的独立用例通过 `make k8s-test-rate-limiter` 运行，详见[并发限流用例清单](../components/rate-limiter/docs/k8s-e2e-cases.md)。环境要求和结果位置见 [Kubernetes 测试说明](../docs/kubernetes-collection-test.md)。

### Go 集成用例

表中的名称与 `--test` 参数一致。通过 `t.Run` 注册的子用例名称列在对应顶层用例的描述里。测试由 Kubernetes Job 执行，Job 编排和日志校验见 [scripts/k8s_integration.py](../scripts/k8s_integration.py)。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `TestCollectionEndToEnd` | 验证普通 JSON、完整 SSE 和缺失 usage 从网关进入 Kafka 和 Doris。检查事件身份、用量及资格、相同事件重放去重和冲突隔离。另验证多份 usage 取最后一份，以及缺少 `[DONE]` 时保留用量并记录未完成原因。子用例为 `json`、`sse`、`unknown`、`multiple_usage`、`missing_done`、`ignored_methods_and_paths`，最后一项验证非白名单方法和路径跳过采集。 | [tests/integration/collection_test.go](../tests/integration/collection_test.go#L92) |
| `TestHTTPRequestPassthroughBoundariesAndSlowUpload` | 校验 256 KiB、超边界 1 字节、1 MiB、慢上传和延迟 SSE 下的正文透传及存储结果。子用例为 `boundary`、`over_limit`、`one_megabyte`、`slow_upload`、`slow_response_without_id_header`。 | [tests/integration/collection_test.go](../tests/integration/collection_test.go#L435) |
| `TestWasmRequestPassthroughFailOpen` | 分别在 `http1` 和 `http2` 下验证正文原样转发、trailer 保留及慢上传时前缀先到上游。每种协议包含 `streaming_json`、`invalid_json`、`oversized`、`32_mebibytes`、`trailers`、`slow_upload`。 | [tests/integration/rewrite_fail_open_test.go](../tests/integration/rewrite_fail_open_test.go#L25) |
| `TestWasmDownloadArtifact` | 请求 Observer 的 Wasm 下载端点，逐字节核对下载产物与本次构建一致。 | [tests/integration/wasm_download_test.go](../tests/integration/wasm_download_test.go#L33) |
| `TestRemoteWasmFailureAndRecovery` | 独立 Envoy 下载 Wasm 失败时业务返回 200、原始正文不变且无采集事件，重试次数有界；修正配置并重建测试 Pod 后恢复已知用量采集。子用例为 `unavailable`、`not_found`、`timeout`、`checksum_mismatch`。 | [tests/integration/wasm_download_test.go](../tests/integration/wasm_download_test.go#L51) |
| `TestWasmLogLevelsAndFailOpen` | 在真实 WASI 环境配置日志级别，注入 Observer 连接失败，检查业务仍成功、错误可诊断、非法级别告警回退，以及日志中的凭据和请求正文脱敏。子用例为 `info`、`debug`、`warn`、`error`、`invalid`。 | [tests/integration/logging_test.go](../tests/integration/logging_test.go#L18) |
| `TestWasmConfigurationDiagnosticsAndFailOpen` | 分别以 `json` 和 `struct` 注入 `multiple_fields`、`field_type` 两类坏配置，检查字段级诊断、正文原样转发及配置和请求敏感内容的保密。 | [tests/integration/logging_test.go](../tests/integration/logging_test.go#L84) |
| `TestWasmHostAllowlist` | 验证 Host 大小写、尾点、端口和多级子域的匹配，以及根域、相似域、IP、非法 Host 的跳过采集行为。伪造转发头不影响匹配，业务正文保持原样。 | [tests/integration/identity_lookup_test.go](../tests/integration/identity_lookup_test.go#L127) |
| `TestBearerPrivacyAndInvalidInputs` | 验证合法、重复、逗号拼接、缺失和非 Bearer 凭据的归属与业务转发，核对 Doris 事件、Kafka 消息及组件日志均未泄漏原始凭据。 | [tests/integration/identity_lookup_test.go](../tests/integration/identity_lookup_test.go#L21) |
| `TestClientRequestIDsRemainSeparateObservations` | 核对客户端请求 ID 的优先级、回退规则与持久化。同一客户端 ID 的重试仍各自生成独立的 `observation_id`。子用例为 `priority`、`retry_fallback`、`empty_fallback`、`invalid_fallback`、`long_fallback`、`duplicate_fallback`、`missing`、`invalid`。 | [tests/integration/request_ids_test.go](../tests/integration/request_ids_test.go#L18) |
| `TestRequestHeadersThroughGatewayToDoris` | 验证用户 ID 请求头的优先级、变更和关闭，以及额外头、重复头和原始 `Content-Length` 的快照，核对事件 JSON、Doris 列和查询视图。 | [tests/integration/request_headers_test.go](../tests/integration/request_headers_test.go#L24) |
| `TestRequestInputTokensThroughGatewayToDoris` | 核对开启和关闭请求体采集时的业务正文、请求模型、输入估算、响应上报用量和有效用量视图。`capture_true`、`capture_false` 分别覆盖 `text`、`empty_text`、`one_million`、`invalid_messages`、`missing_body`、`missing_usage`、`invalid_model`、`missing_model`。 | [tests/integration/request_tokens_test.go](../tests/integration/request_tokens_test.go#L21) |
| `TestRequestBodyDirectToDoris` | 在 Doris 直写模式验证请求正文透传、选择字段的 Map 写入，以及值的 UTF-8 截断和输入估算失败时独立提取字段。 | [tests/integration/request_body_direct_test.go](../tests/integration/request_body_direct_test.go#L24) |
| `TestHTTPNamesThroughKafkaToDoris` | 使用合成服务和客户归属接口查询名称，将旧名称和更新后的快照写入 Kafka、Doris 并核对类型列和视图。子用例为 `http`、`https`。 | [tests/integration/name_snapshots_test.go](../tests/integration/name_snapshots_test.go#L38) |
| `TestCachedHTTPNamesThroughKafkaToDoris` | 验证名称缓存命中、过期刷新、短时故障沿用旧值及客户接口 401 后的归属失效，核对 Kafka 和 Doris 快照一致。子用例为 `http`、`https`。 | [tests/integration/name_snapshots_test.go](../tests/integration/name_snapshots_test.go#L44) |
| `TestDiagnosticRouteIdentityAndSnapshotConflicts` | 验证 route_name 的诊断用途，以及不可变快照冲突的持久标记、重放和有效用量排除。子用例为 `diagnostic_route`、`user_id_conflict`、`tenant_conflict`、`provider_conflict`、`environment_conflict`、`name_conflict`、`client_id_conflict`。 | [tests/integration/route_identity_test.go](../tests/integration/route_identity_test.go#L20) |
| `TestStatisticsProjectionWithSyntheticMappings` | 用合成事件验证统计视图对已归属、未知服务、未知客户、未知用量和明确报告零用量的投影。 | [tests/integration/identity_lookup_test.go](../tests/integration/identity_lookup_test.go#L197) |
| `TestPerformanceThroughGateway` | 通过真实网关核对响应首尾时间、Kafka 事件与 Doris 列的一致性，以及流式响应的 TTFT、TPOT 和缺失 usage 行为。子用例为 `performance`、`performance_missing_usage`。 | [tests/integration/request_performance_test.go](../tests/integration/request_performance_test.go#L148) |
| `TestPerformanceViewsAndReplay` | 用合成事件核对 TTFT、TPOT、冲突隔离和重放去重。子用例为 `reported`、`output_only`、`missing_usage`、`zero`、`one`、`non_streaming`、`incomplete`、`unknown_time`、`unknown_last`、`usage_conflict`、`batched`。 | [tests/integration/request_performance_test.go](../tests/integration/request_performance_test.go#L20) |
| `TestUserDailyMonthlySummaries` | 通过 Kafka 写入包含两个用户、未知用户和重复事件的历史用量，等待 Consumer 回执后执行汇总，核对日/月物化视图的用户分组与用量。 | [tests/integration/request_headers_test.go](../tests/integration/request_headers_test.go#L127) |
| `TestProducerBlackholeIsBounded` | 让连接接受请求但不返回 Kafka 响应，检查 1024 次 `Emit` 在 1 秒内返回，观测丢弃以及超时或 watchdog 指标。 | [tests/integration/collection_test.go](../tests/integration/collection_test.go#L370) |
| `TestSpoolAcknowledgedCrashReplay` | 在子进程确认事件已进入 SQLite 待发队列后终止进程，重开原队列并经 Kafka/Consumer 补发，核对 Doris 明细和有效用量。 | [tests/integration/spool_test.go](../tests/integration/spool_test.go#L24) |
| `TestStreamLoadConfirmationLoss` | 让真实 Doris 完成写入后丢失 Stream Load 确认，核对 Consumer 通过可见 label 恢复、避免重发已可见的批次，并记录正确故障诊断。 | [tests/integration/collection_test.go](../tests/integration/collection_test.go#L259) |
| `TestUnknownSchemaPausesPartition` | 先提交前一批次，随后投递未知 schema 版本，确认 Consumer 转为未就绪，当前 Kafka offset 保持在既有提交位置。 | [tests/integration/collection_test.go](../tests/integration/collection_test.go#L316) |
| `TestConsumerBatchingAndRebalance` | 验证配置的 5000 行批次完整写入，以及第二个 Consumer 加入后多分区消费和再均衡无漏行、无重复。 | [tests/integration/consumer_batching_test.go](../tests/integration/consumer_batching_test.go#L110) |
| `TestConsumerBatchByteLimit` | 写入大记录触发字节数门槛，检查 Consumer 按字节拆批且提交到预期 offset。 | [tests/integration/consumer_batching_test.go](../tests/integration/consumer_batching_test.go#L149) |
| `TestConsumerShutdownReplaysPartialBatch` | Consumer 持有未刷出的部分批次时停止，检查退出有界且后续实例从未提交位置重放，无漏行或重复。 | [tests/integration/consumer_batching_test.go](../tests/integration/consumer_batching_test.go#L163) |
| `TestConsumerMaximumBatchLimits` | 验证允许的最大行数和字节数配置，检查对应负载按预期整批落库和提交。子用例为 `20000_rows`、`16_MiB_valid_events`。 | [tests/integration/consumer_batching_test.go](../tests/integration/consumer_batching_test.go#L212) |
| `TestConsumerLongFlushRebalanceAndReplay` | 将刷批间隔设为 10 分钟，检查部分缓冲仍能再均衡、退出有界，后续实例重放并提交所有未完成记录。 | [tests/integration/consumer_batching_test.go](../tests/integration/consumer_batching_test.go#L256) |
| `TestConsumerRealOneMinuteIdleFlush` | 向分区投递单条事件后保持空闲，用真实时间验证满 1 分钟才刷批，随后记录可见并提交 offset。 | [tests/integration/consumer_batching_test.go](../tests/integration/consumer_batching_test.go#L296) |
| `TestConsumerSlowBatchAndRebalance` | 延迟 Doris 多阶段写入，核对明细、拒绝记录、汇总通知、批次回执的写入顺序。批次回执可见前 offset 不推进，再均衡后无重复写入。 | [tests/integration/consumer_timeouts_test.go](../tests/integration/consumer_timeouts_test.go#L48) |
| `TestConsumerMaintenanceDeduplication` | 验证 260 条历史冲突合并为两个维护写入批次，重启后已确认事实不重复写入，新增证据只补充对应的汇总通知。 | [tests/integration/consumer_maintenance_test.go](../tests/integration/consumer_maintenance_test.go#L51) |
| `TestDSNCredentialsEndToEnd` | 使用合成 Doris 用户验证 DSN 同时用于 SQL 和 Stream Load。核对错密码导致未就绪、无位点提交且日志保护凭据，恢复后可写入并推进 offset。 | [tests/integration/doris_credentials_test.go](../tests/integration/doris_credentials_test.go#L99) |
| `TestDirectSpoolCrashReplay` | 在 Doris 直写的通知前或回执后终止进程，重开同一 SQLite 队列并核对明细、有效用量、回执和通知的幂等恢复。子用例为 `before_notifications`、`after_receipt`。 | [tests/integration/direct_spool_test.go](../tests/integration/direct_spool_test.go#L67) |
| `TestObserverOutputModeSwitch` | 双向切换 Kafka 和 Doris 直写模式，核对旧积压按原目的地补发，新事件走当前模式，并检查入库的来源字段。 | [tests/integration/direct_spool_test.go](../tests/integration/direct_spool_test.go#L153) |
| `TestDirectSpoolThroughput` | 以约 960 条事件/秒注入直写事件，观察稳态、Doris 不可写时 SQLite 积压及恢复期间继续写入并追平，记录吞吐和磁盘使用。 | [tests/integration/direct_spool_test.go](../tests/integration/direct_spool_test.go#L211) |
| `TestDirectSpoolSummary` | 核对直写事件、批次回执与汇总通知的关联，再由 Usage Worker 刷新并校验日/月物化视图的请求数和 token。 | [tests/integration/direct_spool_test.go](../tests/integration/direct_spool_test.go#L301) |

### Istio 部署与扩容专项（`deployment`）

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| Istio 部署与 Wasm 激活 | 启动隔离的网关、Observer、fixture 及 Kafka 模式的 Consumer，检查激活的 ECDS 订阅并显式重推。Kafka 模式还核对 Pod 状态、网关镜像及经 STRICT mTLS 下载的 Wasm 摘要。 | [scripts/k8s_collection.py（部署）](../scripts/k8s_collection.py#L669)、[产物及 Pod 检查](../scripts/k8s_collection.py#L619) |
| EnvoyFilter 选择器和命名空间 | 分别使用错误的工作负载标签及命名空间，验证插件未生效时健康请求仍成功，恢复正确配置后重新激活。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L445) |
| 同命名空间工作负载隔离 | 应用不同名称和选择器的第二份 EnvoyFilter，核对原有 EnvoyFilter 的版本和配置保持一致，原网关插件仍可激活。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L461) |
| `json` | 测试带查询参数的非流式模型请求，检查业务成功以及两类采集事件、已知用量和来源字段落库。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L487) |
| `sse` | 测试流式请求，校验完整的 SSE 终止标记、已知用量以及事件和来源字段。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L487) |
| `unknown` | 流式上游省略 usage，业务 SSE 仍完整，Doris 用量为 NULL 且不计入有效用量。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L487) |
| 非白名单方法和路径 | 发送非白名单方法、近似路径和健康请求，核对网关采集计数及 Doris 事件数。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L547) |
| Consumer 停止与恢复 | 核对 Doris 可见回执、分区起点和 Kafka 位点，缩容 Consumer 至 0 再恢复至 1，验证消费组成员和已提交位点。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L577) |
| 网关扩容 | 网关从 1 个副本增至 2 个，沿用同一 EnvoyFilter 并重推，逐个副本验证采集和运行时实例标识，累计 18 条事件消费追平。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L521) |
| Kafka 局部分区故障 | 暂停承载部分分区的 broker，验证业务成功、健康分区继续投递、故障分区产生积压且恢复后补齐。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L766) |
| Kafka 全部不可写与 Observer Pod 更换 | 暂停两个 broker，确认 6 条事件落盘。重建 Observer Pod 后从原卷恢复积压，Kafka 恢复后逐条补齐并清空队列。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L766) |
| Observer 待发队列额度不足 | 把磁盘额度设为 1 字节，验证 3 个业务请求仍返回 200，并在指标中计入 6 条丢弃事件。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L812) |
| Doris 直写及 PVC 恢复 | 以 `--group deployment --observer-output-mode doris` 单独运行。在无 Kafka 和 Consumer 的命名空间验证直写、Doris 不可写时业务放行、积压跨 Pod 恢复、逐条补发以及用量和汇总通知。 | [scripts/k8s_collection.py](../scripts/k8s_collection.py#L707) |

Kubernetes 各组还会检查本轮依赖 Pod 就绪且未重启，并比对既有 Istio 网关在测试前后的身份与重启次数。公共检查见 [scripts/k8s_collection.py](../scripts/k8s_collection.py#L894)。

### Istio ECDS 故障专项（`ecds`，7 项）

各场景使用真实 Istio 网关，检查故障时监听器可用、业务返回 200、正文摘要一致、故障指标触发且业务无采集事件。每项也覆盖切换到 Lua 关闭态后的透传。模拟下载端点位于 [tests/integration/fixture/main.go](../tests/integration/fixture/main.go#L43)。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `slow` | 下载延迟时网关无需等待 Wasm 即可转发。下载完成后在同一 Pod 显式重推，验证 SSE 和入库恢复，再注入无效运行时验证热更新拒绝和业务连续性。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L26) |
| `not_found` | 下载端点返回 HTTP 404，验证故障触发后由默认过滤器透传。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L26) |
| `timeout` | 下载超时，验证故障触发后业务仍成功且无采集事件。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L26) |
| `checksum_mismatch` | 下载内容与配置的 SHA-256 不符，验证拒绝产物时业务仍能原样转发。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L26) |
| `unavailable` | 下载目标不可连接，验证连接故障触发及默认透传。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L43) |
| `corrupt` | 下载摘要正确但内容不是有效 Wasm 模块，验证加载失败时业务透传。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L39) |
| `invalid_config` | 使用字段类型错误的 Struct 配置，验证插件拒绝并透传。修正配置并显式重推后，在同一 Pod 核对 SSE 及采集恢复。 | [scripts/k8s_ecds.py](../scripts/k8s_ecds.py#L41) |

## 独立 Doris 汇总集成测试

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `TestDorisNestedSummaries` | 通过 `make summary-test` 在临时 Doris 库运行。验证迁移可重复应用、日/月嵌套物化视图、T+1 调度、北京时间跨天跨月、保留边界、冲突回撤、零行替换和任务确认丢失后的恢复。 | [internal/summaryworker/worker_integration_test.go](../internal/summaryworker/worker_integration_test.go#L68) |

## 本地 Docker 采集回归与容量专项

这些入口使用真实 Envoy、Observer 和 Kafka 发送合成业务流量，再启动 Consumer 和 Doris 对账。负载生成、合成模型和对账共用 [tests/capacity/main.go](../tests/capacity/main.go)，运行环境见 [采集容量测试说明](../docs/collection-capacity-test.md)。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `collection-regression / baseline` | 通过 `make collection-regression` 运行。无插件基线发送 100 个 16K 合成输入请求，检查业务响应并记录 RSS。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L491) |
| `collection-regression / enabled` | 启用插件，以同样的 100 个请求做对照，核查完整 SSE、Kafka 消费、Doris 用量和 RSS 增量。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L494) |
| `collection-regression / large-body` | 发送 4 个超过 32 MiB 的请求，验证正文能完整上传、业务成功且采集对账正确。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L498) |
| `collection-regression / long-stream` | 发送 2 个持续 65 秒的 SSE 请求，核对业务终态与采集用量。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L499) |
| `collection-regression / missing-usage` | 上游对 10 个请求省略 usage，核对完整业务响应和 Doris 中的 NULL、unknown 与缺失原因。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L500) |
| `collection-fault-test / observer-outage` | 通过 `make collection-fault-test` 发送 10 个 5 秒 SSE 请求，首批 2 个请求进行中重启 Observer。检查 10 个业务响应完整，后续 8 个请求精确对账。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L470) |
| `capacity-test / baseline` | 通过 `make capacity-test` 运行无插件基线。默认单网关开环 200 QPS、60 秒 SSE，预热 60 秒、稳定 300 秒，采样业务吞吐和 RSS。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L491) |
| `capacity-test / enabled` | 启用插件后重跑同一负载，核对输入比例（20% 1M、50% 200K、20% 500K、10% 100K token）、实际接收速率和采集完整性，并检查相对基线的 RSS 增量是否在 2048 MiB 预算内。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L494) |
| `capacity-test / mixed-context` | 通过 `make capacity-test CAPACITY_ARGS='--mode context'` 运行 100 个混合上下文请求，并发 100、60 秒 SSE，逐条校验入库结果。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L455) |

## 第三方 Proxy-Wasm Go SDK 端到端测试（16 项）

入口为 `make -C third_party/proxy-wasm-go-sdk test.e2e`。每个用例用对应上游示例配置启动真实 Envoy，启动与就绪探测见 [third_party/proxy-wasm-go-sdk/e2e/main_test.go](../third_party/proxy-wasm-go-sdk/e2e/main_test.go#L49)。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `Test_dispatch_call_on_tick` | 检查定时回调在两个 context 中重复发起 HTTP 调用，并记录 200 和 503 响应。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L29) |
| `Test_foreign_call_on_tick` | 检查定时回调重复调用宿主的压缩函数。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L45) |
| `Test_helloworld` | 检查示例 Wasm 加载并进入插件启动回调，输出预期日志。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L57) |
| `Test_http_auth_random` | 发送带测试头的 HTTP 请求，检查鉴权允许和拒绝均在真实 Envoy 中出现。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L68) |
| `Test_http_body` | 对 `request` 和 `response` 正文分别检查 `append`、`prepend`、`replace`、`invalid`，核对正文内容及非法操作的回退结果。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L90) |
| `Test_http_headers` | 检查自定义请求头可读，插件增加的响应头可由客户端读取。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L133) |
| `Test_http_routing` | 连续请求直到观测到 primary 和 canary 两类路由响应。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L155) |
| `Test_metrics` | 按请求头值发送不同数量的请求，在 Envoy Prometheus 端点核对计数及标签。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L178) |
| `Test_network` | 检查 TCP 连接打开与关闭、上下游数据回调、远端地址和上游集群元数据。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L221) |
| `Test_postpone_requests` | 通过真实请求检查插件暂停和恢复同一 HTTP context。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L251) |
| `Test_properties` | 验证各路由读取独立属性，对 Cookie、Authorization 和无需鉴权的路由核对响应状态。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L267) |
| `Test_shared_data` | 发出 10 个成功请求，核对 Wasm 共享数据中的计数。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L307) |
| `Test_shared_queue` | 访问两个监听端口，检查请求头、响应头和 TCP 数据摘要进出共享队列。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L329) |
| `Test_vm_plugin_configuration` | 检查 VM 配置和插件配置都能由示例读取。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L356) |
| `Test_json_validation` | 检查缺少示例 JSON 正文时返回 403，有效 JSON 正文通过并返回 200。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L366) |
| `Test_multiple_dispatches` | 检查插件发出的 10 次旁路调用全部完成后恢复原响应。 | [third_party/proxy-wasm-go-sdk/e2e/e2e_test.go](../third_party/proxy-wasm-go-sdk/e2e/e2e_test.go#L400) |
