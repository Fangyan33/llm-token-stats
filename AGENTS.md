# 仓库指引

本仓库是一套基于 Istio 的 AI 网关，包含用量采集、并发限流和 Token 用量限流设计。

使用简体中文交流，保留工作区已有修改。服务入口在 `cmd/`，实现和共享代码在 `internal/`、`pkg/`。采集 Wasm 是独立 Go 模块 `plugins/gateway-observer/`，限流 Wasm 是独立 Go 模块 `plugins/rate-limiter/`，Counter Service 实现在 `internal/counterservice/`。

功能规格放 `docs/spec/`，实现计划放 `docs/spec/plan/`，实测记录放 `docs/verification/`。运行与部署入口见 [README](README.md)，功能状态以规格和实现为准。

## 开发与验证

- 使用 Go 1.25.0、TinyGo 0.40.1、Python 3.10+。Go 用 `gofmt`、小写包名及标准 `testing`。Python 新文件用四空格，测试用 `unittest`。配置采用 `snake_case`，迁移命名为 `NNN_description.sql`。
- 采集、并发限流和 Token 限流统一使用 `github.com/tetratelabs/proxy-wasm-go-sdk v0.24.0` 的仓库内修复版。两个插件模块的 `go.mod` 均固定 `replace github.com/tetratelabs/proxy-wasm-go-sdk => ../../third_party/proxy-wasm-go-sdk`。上游同版本缺少本地补丁。保留 TinyGo 0.40.1 宿主缓冲区所有权修复、有效上下文同步和 gRPC 回调修复，ABI 固定为 `proxy_abi_version_0_2_0`。更新 SDK 或工具链时按 [PATCHES.md](third_party/proxy-wasm-go-sdk/PATCHES.md) 核对补丁，重跑两插件 ABI、内存所有权和真实网关故障放行测试。
- 修改 `.proto` 后执行 `make generate`。协议变更同步更新 Schema、配置、迁移、合成样例和文档。SDK 修改记入 [PATCHES.md](third_party/proxy-wasm-go-sdk/PATCHES.md)，保留许可证。
- 开发执行完整 `make test`，按影响选 E2E，覆盖相应边界、故障或重放。网关改动需执行 `make wasm` 的 ABI 检查，`make k8s-test` 已包含。加载、传输或 fail-open 改动需验证故障下的真实转发。汇总逻辑改动另执行 `make summary-test`。
- E2E 使用 Docker、`kind-kind`、Kubernetes 1.22.17 和 Istio 1.13.5，采集网关及临时 Envoy 固定为 `istio/proxyv2:1.13.5`。用 `python3 scripts/k8s_collection.py test --list-tests` 列出用例，再用 `make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestXxx'` 或 `--group` 筛选。双插件用 `coexistence`，并发限流用 `make k8s-test-rate-limiter`。详见 [E2E 手册](docs/collection-testing.md#kubernetes-端到端测试)。
- 报告实际运行的组和用例，所选用例须全部通过。区分定向、全量、本地及生产 G0–G5 验收。每次 E2E 后执行 `kubectl --context <本次测试的 context> delete namespaces <本次创建的命名空间>`，保留本地诊断。

## 命名

- 项目镜像仓库最后一段及 Kubernetes 对象（含派生 Pod、PVC）使用 `llm-token-stats-` 前缀，镜像版本沿用 Git tag/commit，资源改名同步更新引用。官方镜像、Namespace、外部 Istio 及 Kubernetes 系统对象保留原名。文件、二进制、协议、topic/group、数据库和指标沿用现有名称。
- 采集 EnvoyFilter 默认固定为 `llm-token-stats-envoyfilter-wasm`，启用、关闭和升级保持同名。多网关独立配置用 `--envoyfilter-name` 分配不同名称，自定义名须为带项目前缀的 DNS 标签，最多 63 字符。
- 合仓迁入的限流 Redis、Counter Service 和 EnvoyFilter 沿用旧发行包对象名。旧源码清单部署通过显式参数保留对象身份。新镜像和测试辅助对象遵循前缀规则。

## 采集铁律

**业务转发优先，允许漏采。采集故障必须 fail-open，禁止拒绝、终止或无限暂停业务请求。**

- 业务直接经网关到模型服务。Wasm 有界异步旁路，Observer 定稿后写入本副本 SQLite，再直写 Doris 或发 Kafka。Kafka 模式由 Consumer 确认 Doris 可见后提交 offset。正文和密钥禁止写入日志，凭据使用环境变量或 Secret。
- 请求和响应回调直接 `Continue`。默认不读取请求正文，启用 `request_body_capture_enabled` 后只按最多 16 KiB 单片旁路发送。响应同样按最多 16 KiB 单片发送，并保留原回调时间。JSON、SSE、tokenizer 和计时解析在 Observer 完成，Wasm 禁止解析、校验、完整缓冲或改写正文。
- 输入估算只写 `request_started.usage.input_tokens`，来源为 `estimated`，失败保留 `null/unknown`。响应只用服务端上报值，缺失保留 `null/unknown`。请求估算不补齐响应，不计入有效用量。完整合法请求的 `request_model` 仅写入开始事件，其余保持 `null`。
- 每 Worker 使用固定数量共享 gRPC 流，结束单个观察不关闭共享流。Pod 级 SharedData CAS 统一限制所有 Worker 的观察、待发和未确认记录。额度不足时立即跳过，超时或传输故障时有界清理，业务和旁路均不重发。
- 加载、初始化、配置、旁路、指标和入库均须故障放行。加载须具备可验证的透传兜底。验收须覆盖修改涉及的故障阶段，说明 VM/Envoy 宿主故障等未覆盖边界。配置 `fail_open: true` 和单元测试不能替代真实转发验证。
- 容量目标为单 Pod 200 QPS、60 秒流，输入分布为 20% 1M、50% 200K、20% 500K、10% 100K。额外 RSS 上限为每 Pod 2048 MiB，含 Wasm 与 Envoy native 状态，以启用前后的实测对照验收。详见 [采集规格](docs/spec/gateway-collection.md)。

## 限流插件链路故障必须 fail-open

业务可用性优先于限流。插件及其依赖的任一节点失败、异常、超时或过载，必须跳过故障功能并继续转发业务请求；不得因此拒绝、无限挂起或中断业务流，也不得回退到本地限流阻断业务。

- 覆盖全链路：Wasm 下载、校验、加载、初始化、运行，Counter Service、Redis、acquire/renew/release、异步回调。
- 保留加载保障：限流插件使用 ECDS 独立加载及透传默认配置，同时设置 `fail_open: true` 和 `vm_config.nack_on_code_cache_miss: true`；业务配置错误应记录日志并禁用功能，不得阻止代理启动或监听器就绪。
- 保留执行保障：外部调用必须有超时，暂停请求必须有独立超时恢复并忽略迟到的拒绝；续约和释放异常不得影响业务流。
- 区分有效策略与故障：仅 `HTTP 200 + allowed=false` 且原因为 `limit_exceeded` 时，按配置拒绝（默认 429）；内部错误、未知原因、缺字段或非法响应一律放行。业务上游自身错误原样透传。
- 相关改动必须验证故障放行和正常策略拒绝；加载及运行时改动须通过真实 Istio 故障注入验证，明确区分本地验证与生产验收。
