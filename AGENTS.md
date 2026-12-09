# Repository Guidelines

## 项目结构与模块组织

- `cmd/observer/`、`cmd/consumer/` 是服务入口；`internal/` 存放实现，`pkg/` 存放共享代码。
- `plugins/gateway-observer/` 是独立 Go 模块；SDK 扩展位于 `third_party/proxy-wasm-go-sdk/`。
- `api/` 定义 Protobuf 与事件 Schema，`gen/` 保存生成代码。
- `tests/` 存放契约与集成测试，`testdata/collection/` 保存合成事件及规范编码、摘要样例。
- `configs/`、`deploy/`、`migrations/` 分别管理配置、部署和数据库迁移；设计在 `docs/`，实现计划在 `docs/spec/plan/`，构建产物在 `dist/`。空目录及 `web/portal/` 不代表功能已实现。

## 构建、测试与本地开发

使用 Go 1.25.0、TinyGo 0.40.1、Python 3.10+；E2E 测试需要本地 kind Kubernetes 1.22.17、Istio 1.13.5 控制面、隔离采集网关及临时 Envoy 使用 proxyv2:1.14.6（Envoy 1.22.7-dev）和 Docker（构建并导入镜像）。以下命令均在仓库根目录执行：

| 命令 | 用途 |
| --- | --- |
| `make build` | 构建 Observer、Consumer 和测试 fixture |
| `make wasm` | 构建 Wasm 并检查 ABI |
| `make test` | 契约校验、Python 测试及主模块和插件的 Go 竞态测试 |
| `make local-up` | 构建完成后启动 Envoy、Kafka、Doris 联调栈 |
| `make k8s-test` | 在隔离 Kubernetes 命名空间执行 E2E；通过 `K8S_TEST_ARGS` 筛选用例或专项组，不传筛选参数时执行全量 |
| `make summary-test` | 独立验证 Doris 日／月汇总，需要可用的 Doris |
| `make k8s-clean` | 清理测试命名空间及其中的 Kafka、Doris 和临时数据，保留本地诊断 |
| `make generate` | 从 Protobuf 重新生成 Go 代码 |
| `python3 scripts/local_collection.py stop` | 停止联调栈并保留数据 |

生成工具版本和配置说明见 [组件运行说明](docs/collection-components.md)。

## 编码风格与命名

Go 使用 `gofmt` 和标准 Tab 缩进，包名保持小写。新 Python 文件采用四空格缩进，修改已有文件时保持原风格。配置字段沿用 `snake_case`，迁移使用 `NNN_description.sql`。修改 `.proto` 后重新生成，避免手改 `gen/`；SDK 修改须记录在 `PATCHES.md` 并保留许可证。

### 镜像与 Kubernetes 对象命名

- 项目构建的镜像仓库名最后一段必须以 `llm-token-stats-` 开头，例如 `registry/team/llm-token-stats-observer:<tag>`；版本沿用现有 Git tag/commit 规则。官方依赖镜像保留原名。
- 项目声明的 Kubernetes 对象（包括 Kafka/Doris、ConfigMap、Secret、Job、CronJob、RBAC、Lease、测试辅助对象和 PVC 模板）必须以 `llm-token-stats-` 开头；同步维护选择器、Service DNS、挂载和其他资源引用，确保派生的 Pod/PVC 名称也符合规范。
- EnvoyFilter 默认名称固定为 `llm-token-stats-envoyfilter-wasm`，不自动添加摘要。同一命名空间多网关独立配置时，渲染和打包通过 `--envoyfilter-name` 显式指定不同名称；自定义名称必须符合前缀规范且为不超过 63 字符的 DNS 标签。启用态、关闭态和版本更新使用相同名称。
- 合仓迁入的限流 Redis、Counter Service 和 EnvoyFilter 沿用旧发行包 Kubernetes 对象名称。升级直接应用过旧源码清单的部署时，通过显式参数沿用旧对象身份。测试辅助对象和新镜像遵循项目统一前缀。
- Namespace、用户指定命名空间、已有外部 Istio 资源及 Kubernetes 自动提供的系统对象保留名称。现有源代码目录、文件、二进制及 Wasm 文件名无需改名；协议、topic/group、数据库和指标不因命名规范改名。

## 测试要求

Go 使用标准 `testing`，文件命名为 `*_test.go`、函数命名为 `TestXxx`；Python 使用 `unittest`。根目录 `go test ./...` 不覆盖独立插件模块。后续开发执行完整 `make test`，并根据当前改动的影响选择相关 E2E，无需每次执行全量端到端测试。当前没有固定覆盖率门槛；行为变更应覆盖对应边界、故障或重放场景。协议变更同步更新 Schema、配置、迁移、合成样例及相关文档。

使用 `python3 scripts/k8s_collection.py test --list-tests` 查看 Go 顶层用例和专项组；通过 `make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestXxx'` 运行指定用例，`--test` 可重复指定并运行其全部子用例。`--group deployment` 运行部署与扩容验收，`--group ecds` 运行 ECDS 故障与恢复，`--group integration` 运行全部 Go 集成用例；采集组和用例可组合。双插件共存使用独立的 `--group coexistence`，并发限流测试使用 `make k8s-test-rate-limiter`。不传筛选参数时保留采集全量入口，仅在明确需要时使用。清理只传相同的集群与命名空间参数，不带筛选参数。

网关链路变更保留 `make wasm` 的构建和 ABI 检查（`make k8s-test` 已包含）；涉及加载、传输或 fail-open 的改动必须选择对应故障场景。汇总逻辑改动另执行相关 `make summary-test`。验证报告应列出实际运行的组和用例，所选用例必须全部通过，禁止将定向通过称为全量通过；本地通过不代表生产 G0–G5 验收完成。

每次E2E测试完成以后，都使用 `kubectl delete namespaces <本次测试创建的namespace>` 清理测试资源 

## 采集边界与配置安全

保持业务直接经过网关到模型服务；Wasm 有界旁路发送，Observer 原生 Producer 写 Kafka，Consumer 确认 Doris 可见后提交 offset。采集失败应放行业务，未知用量保留 `null/unknown`。正文仅临时处理，不把正文或密钥写入日志；凭据使用环境变量或 Secret，禁止提交。生产模板需按实际环境渲染并完成验收。

## 铁律：采集故障必须 fail-open 放行业务

**业务正常转发优先于采集完整性，允许漏采，禁止因采集故障拒绝、终止或无限暂停业务请求。**

- 覆盖插件加载、初始化、配置、正文改写、观测、指标及 Kafka/Doris 写入各阶段；采集链路必须有界、异步，故障时降级或跳过采集。插件加载不得成为业务网关可用的必需依赖，必须具备可验证的透传兜底。
- 请求头、正文和响应回调直接 Continue。请求正文默认不得读取；显式开启 request_body_capture_enabled 时只允许按最多 16 KiB 有界旁路发送，禁止解析、校验、完整缓冲或改写，JSON 和 tokenizer 仅在 Observer 处理。输入估算只写 request_started 的 usage.input_tokens，source 为 estimated，失败保留 null/unknown；响应 usage 只接受服务端 reported/unknown，缺失时不得用请求估算补齐或补零。请求估算不得进入有效用量汇总。`request_model` 仅在 Observer 从完整合法正文提取后写入 request_started；关闭采集、缺失或非法时为 null，响应事件该字段保持 null。
- Wasm 按最多 16 KiB 分片旁路发送响应及原始回调时间；可选请求体也须有界分片发送；SSE、usage 和性能解析放在 Observer。每 Worker 使用固定数量共享 gRPC 传输流，单个观察关闭不得关闭共享流。
- Pod 级 SharedData CAS 额度覆盖所有 Worker 的观察数及待发、未确认记录；不等待额度，不重发业务或旁路。共享传输失败、超时或资源不足时有界清理并继续业务。
- 插件额外 RSS 的验收上限为每 Pod 2048 MiB，包含 Wasm 与 Envoy native 状态；逻辑字节额度不能替代 RSS 对照实测。容量目标为单 Pod 200 QPS、60 秒流，输入分布为 20% 1M、50% 200K、20% 500K、10% 100K；必须区分本地验证与生产同规格验收。
- `fail_open: true` 不是全阶段保证。涉及加载或传输路径的变更必须验证故障下的真实转发，并明确 VM/Envoy 故障等未覆盖边界，禁止将配置开关或单元测试等同于完整验收。

## Agent 指引

与用户交流使用简体中文；尊重工作区已有修改，不覆盖无关变更。
