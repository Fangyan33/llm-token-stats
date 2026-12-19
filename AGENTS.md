# 仓库指引

## 1. 项目与协作约定

使用简体中文，保留已有修改。Istio 网关已支持用量采集、并发限流和 Token 限流。

- 部署见 [README](README.md)。规格、计划、实测记录依次放在 `docs/spec/`、`docs/spec/plan/`、`docs/verification/`。
- 禁止记录正文和密钥，凭据使用环境变量或 Secret。

## 2. 开发环境与依赖

- 使用 Go 1.25.0、TinyGo 0.40.1、Python 3.10+。Go 用 `gofmt`、小写包名及标准 `testing`。Python 新文件用四空格，测试用 `unittest`。配置采用 `snake_case`，迁移命名为 `NNN_description.sql`。
- `plugins/gateway-observer/` 和 `plugins/rate-limiter/` 均为独立 Go 模块。SDK 锁定仓库修复版 v0.24.0，禁止回退上游。两处 `go.mod` 均保留 `replace github.com/tetratelabs/proxy-wasm-go-sdk => ../../third_party/proxy-wasm-go-sdk`，ABI 固定为 `proxy_abi_version_0_2_0`。
- 更新 SDK 或工具链时按 [PATCHES.md](third_party/proxy-wasm-go-sdk/PATCHES.md) 逐项核对并保留补丁，重验两插件 ABI、内存所有权和真实网关故障放行。修改 SDK 须更新补丁记录并保留许可证。

## 3. 构建、测试与验收

- 修改 `.proto` 后执行 `make generate`，协议变更同步更新 Schema、配置、迁移、合成样例和文档。
- 除纯文档外，执行完整 `make test`，按影响选择 E2E，覆盖相关边界、故障或重放。汇总改动加跑 `make summary-test`，网关改动执行 `make wasm`（已包含在 `make k8s-test` 中）。
- E2E 使用 Docker、`kind-kind`、Kubernetes 1.22.17 和 Istio 1.13.5。采集网关和临时 Envoy 固定用 `istio/proxyv2:1.13.5`。采集用 `make k8s-test`，双插件选 `coexistence` 组，并发限流用 `make k8s-test-rate-limiter`，详见 [E2E 手册](docs/testing-guide.md#kubernetes-端到端测试)。Token 配额本地测试见 `internal/tokenquota/` 和 `internal/counterservice/handler/`，由 `make test` 覆盖。
- 报告实际运行的组和用例，所选用例须全部通过。区分定向与全量、本地与生产 G0–G5 验收。每次 E2E 后保留本地诊断，执行 `kubectl --context <本次上下文> delete namespaces <仅本次新建的命名空间>`。

## 4. 资源命名与兼容性

- 项目镜像仓库最后一段及 Kubernetes 对象（含派生 Pod、PVC）用 `llm-token-stats-` 前缀。镜像版本沿用 Git tag/commit，改名同步更新引用。官方镜像、Namespace、外部 Istio、系统对象及文件、二进制、协议、topic/group、数据库和指标保留原名。
- 采集 EnvoyFilter 默认名为 `llm-token-stats-envoyfilter-wasm`，启停和升级保持同名。多网关用 `--envoyfilter-name` 分配不同名称，须为带项目前缀、最多 63 字符的 DNS 标签。
- 合仓迁入的限流 Redis、Counter Service 和 EnvoyFilter 沿用旧发行包对象名。旧源码清单部署用显式参数保留对象身份。新镜像和测试辅助对象遵循前缀规则。

## 5. 网关通用故障放行原则

**业务转发优先。采集允许漏采，限流仅跳过故障策略。任何插件或依赖故障均须 fail-open，禁止因此拒绝、中断或无限暂停业务请求。**

- 从 Wasm 下载、校验、加载、初始化、配置到运行、异步回调和外部依赖，异常、超时或过载均须放行。加载须有可验证的透传兜底。业务上游错误原样透传。
- 加载、传输或故障放行改动须在真实网关验证故障下的业务转发。限流改动还须验证正常策略拒绝，加载及运行时改动须在真实 Istio 注入故障。覆盖受影响阶段，注明 VM/Envoy 宿主等未覆盖边界。仅配置 `fail_open: true` 或通过单测不足以验收。

## 6. 插件专项约束

### 6.1 用量采集

- 业务经网关直达模型服务，Wasm 有界异步旁路，Observer 定稿写入本副本 SQLite 后直写 Doris 或发 Kafka。Consumer 确认 Doris 可见后提交 offset。旁路、指标和入库故障均不得影响转发。
- 采集本身的请求和响应回调直接 `Continue`。默认不读请求正文，开启 `request_body_capture_enabled` 后才旁路发送。请求和响应每片最多 16 KiB，保留响应原回调时间。JSON、SSE、tokenizer 和计时解析由 Observer 完成。采集逻辑禁止解析、校验、完整缓冲或改写正文。
- 仅显式开启 `inject_stream_usage_enabled` 时，Wasm 可为流式聊天请求暂缓转发、解析并补入缺失的 `stream_options.include_usage: true`，保留客户端显式值。正文上限 512 KiB，Pod 独立缓冲预算 128 MiB，首片起最多等待 500 ms。超限、超时或失败时放行原正文。
- 输入估算仅写 `request_started.usage.input_tokens`，标为 `estimated`，不补齐响应或计入有效用量。响应只用服务端上报值。估算失败或上报缺失保留 `null/unknown`。`request_model` 仅在完整合法请求的开始事件写入，其余为 `null`。
- 每 Worker 使用固定数量共享 gRPC 流，单次观察结束不关流。Pod 级 SharedData CAS 跨 Worker 限制观察、待发和未确认记录。额度不足立即跳过，超时或传输故障有界清理，业务和旁路均不重发。
- 单 Pod 目标为 200 QPS、60 秒流，启用前后额外 RSS ≤ 2048 MiB（含 Wasm 和 Envoy native 状态）。负载分布和对照实测见[采集规格](docs/spec/gateway-collection.md#11-容量与验收)。

### 6.2 并发与 Token 限流

- 限流插件使用 ECDS 独立加载、透传默认配置、`fail_open: true` 和 `vm_config.nack_on_code_cache_miss: true`。业务配置错误须记录并禁用对应功能，不得阻止代理启动或监听器就绪。
- Counter Service、Redis 等依赖故障禁止回退到本地限流阻断业务。外部调用须有超时，暂停请求须独立超时恢复并忽略迟到的拒绝。内部错误、未知原因、缺字段或非法响应均跳过对应策略。
- **并发限流** 仅当 acquire 返回 HTTP 200、`allowed=false` 且 `reason=limit_exceeded` 时按配置拒绝（默认 429）。renew/release 异常不得影响业务流。
- **Token 限流** 双启用时先检查 [Token 配额](docs/spec/user-token-quota.md)。仅接受超时前的 HTTP 200 有效拒绝决策。缺少必需用户身份且重试秒数为零时返回 400，额度耗尽且重试秒数为正时返回 429 并附 `Retry-After`。拒绝后不申请并发槽，其余情况继续并发检查。
