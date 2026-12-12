# 采集组件本地验证记录

从 2026-10-13 起，本报告按日期记录各轮本地验证。首轮使用指定版本的公开 Envoy 镜像和合成请求，未验证私有集群或生产容量。早期实现见[计划](../archive/implementation/gateway-collection-implementation.md)，运行步骤和待验收项见[运行说明](../collection-components.md)。

每节结论只适用于当时的代码、环境和验收标准。当前行为见[网关采集](../spec/gateway-collection.md)和[归属查询](../spec/identity-lookup.md)。

## 工具与产物

- Go 1.25.0，TinyGo 0.40.1（LLVM 20.1.1），SDK 基底 v0.24.0；扩展摘要与二进制 SHA-256 由 `make manifest` 保存到 `dist/collection-manifest.json`。
- protoc 29.3 / protoc-gen-go v1.36.5 / protoc-gen-go-grpc v1.5.1；生成的标准代码已入仓库。
- 真实 Envoy 版本输出：`725ec273d665639aa9f6e0e9014af562a457c2f4/1.21.3-dev/Clean/RELEASE/BoringSSL`。
- Kafka 3.9.2、Doris 4.1.3；实际镜像摘要见[镜像锁定记录](../../deploy/local/images.lock.json)。本地 Envoy 使用静态配置，未接入 Istio 控制面。

## 执行结果

| 检查 | 结果 |
| --- | --- |
| `make test build` | 契约一致性、6 份 Python/Go 编码与摘要 golden、20 项 Python 测试、根模块/插件 Go 竞态测试及三个本地程序构建通过 |
| TinyGo wasi/scheduler=none 构建、ABI 检查 | 通过；真实旧版 Envoy 成功加载、调用 gRPC hostcall 与接收 ACK |
| SDK `go test ./proxywasm/internal ./proxywasm/proxytest` | 通过 |
| `go vet ./...`、`go mod verify`、`git diff --check` | 通过 |
| 最终 `go test -tags=integration -race -v ./tests/integration` | 通过，16.000 秒 |
| 普通 JSON、SSE、响应 trailers | 两事件入库；reported 输入 10、输出 4、总量 14，complete、usage_eligible=1 |
| usage 缺失 | unknown，输入/输出 NULL，不进入有效用量统计 |
| 同事件重放、不同变体 | 原始同摘要去重；不同摘要保留，永久冲突标记、请求投影隔离、日期通知与消费凭据可见 |
| 未知 schema | 隔离测试 topic/group 的分区暂停；已提交 next offset 保持 1，不越过未知记录 |
| BE 写成功后断开 HTTP 确认 | 原 label 事务及行键确认成功；同 label 再调用未再次发送 HTTP |
| TCP Kafka 连接黑洞 | 1024 次 Emit 保持非阻塞、有界拒收；超时释放/保护路径触发 |
| HTTP1 正文 256 KiB、256 KiB+1、1 MiB | 上游完整正文 SHA-256 与输入相同，无截断或重复；超限取消观察，业务继续 |
| HTTP1 chunked 中途停顿 2.2 秒 | Root 超时恢复业务原文；尾片观察边界不可信时取消旁路，partial/unknown，NULL、不可统计 |
| 延迟 200ms 的正常 SSE 响应 | Start ACK 的唯一 UUID 进入响应头，与入库事件关联一致；重复伪造头移除 |

## 发现与处理

原请求头 Pause 在 ext_authz 恢复路径中延迟正文回调到超时，正常 SSE 返回 422。用户确认请求头 Continue、正文有界 Pause/改写后修复。

慢上传异步 Resume 后尾片可能不完整经过 Wasm，保守取消观察并保持 unknown；不推测完整正文。固定 franz-go 的 RecordRetries(0) 阻止首次发送，使用 1 表示仅首次尝试；发送不确定时不补发。

最终测试停止发压后，Wasm 的 active_streams、inflight_bytes、inflight_messages、active_rewrites、rewrite_reserved_bytes 均为 0；Observer active_streams/parser_reserved_bytes、Producer pending_events 均为 0；Consumer 完成初始水位审计后 `/readyz` 返回 200。

该证据证明本次合成测试状态释放，不代表长期 GC/RSS 或热更新存活代数已达标。

## 剩余验收

私有镜像、真实 Auth、生产 Istio/K8s 发布与网格验证、HTTP2 慢上传、断开与热更新交叉、真实进程崩溃/rebalance/保留期丢失恢复、峰值两倍与 24 小时压测、10 分钟 SSE、延迟目标、灰度回退仍待 G0–G5 执行。汇总 Worker/平台 API 属于后续子项。


## 2026-10-15 Observer Wasm 下载验证

本次将 Wasm 随 Observer 镜像发布，网关使用原生 `code.remote`、专用 HTTP 集群和实际文件 SHA-256 下载。本地网关只挂载生成的 Envoy 配置，不挂载 `dist/` 或 Wasm 文件；先前日期的结果保持原义。

| 检查 | 结果 |
| --- | --- |
| `make test build wasm` | 28 项 Python 测试、主模块及插件 Go 竞态测试、三个服务/fixture 构建、TinyGo 构建与 ABI 检查通过 |
| 下载服务单元测试 | GET/HEAD、内容/长度/ETag、固定路径隔离、405、8 并发上限与 503、缺失/非法文件、端口冲突及正常关闭通过 |
| 配置与渲染 | 省略下载配置保持兼容；启用配置默认 9093，文件必填；渲染摘要随实际产物变化，保持 Pod UID 选择器与默认关闭 |
| `make local-up` | 保留原 Kafka/Doris 数据卷，渲染下载摘要；Observer 下载内容核对成功后重建网关 |
| `GOFLAGS='-count=1' make local-test` | 通过，280.754 秒；真实远程下载后的 JSON/SSE、unknown、Doris 入库与重放、正文边界和 Consumer 恢复场景通过 |
| 独立固定 Envoy 下载故障 | 不可达、404、5 秒超时、摘要错误四种冷启动均在下载结束后放行业务，合成请求正文 SHA-256 不变，未产生采集事件；可达故障服务均只有一次下载尝试 |
| 故障恢复 | 修正下载地址/摘要并重启各自临时 Envoy，随后请求生成 known 用量并实际写入 Doris；结束后删除临时容器，未重启共享网关 |
| Observer 镜像运行 | 目录权限 0755、文件权限 0444；非 root 用户 65532，仅挂载服务配置，不挂载 Wasm；Kafka 指向不可达端口时仍下载到镜像内的正确文件，SIGTERM 后退出码为 0 |
| 静态及文档检查 | 新增 Go 包与入口 `go vet`、README/运行说明 shell 示例 `bash -n`、契约文档一致性及 `git diff --check` 通过 |

镜像构建初次因容器直连 Go 模块代理失败；使用现有主机代理与主机网络完成构建，未修改依赖源或提交代理凭据：

```sh
docker build --network=host \
  --build-arg HTTP_PROXY --build-arg HTTPS_PROXY --build-arg NO_PROXY \
  -f deploy/observer/Dockerfile -t metering-observer:wasm-download-test .
```

Wasm SHA-256 为 `a15b181ff3e59385e64aa2ba0e3d3df72be0d84e21a4b12137d37dcc24f7316b`；工具版本与构建文件摘要由本次 `make manifest` 更新至 `dist/collection-manifest.json`。

单版本服务不承诺旧网关重启仍取得旧文件，也不承诺下载失败后自动恢复采集。本节是当时公开 Envoy 的静态配置验证；本地真实 Istio 控制面与网格 mTLS 的后续结果见下一节，私有镜像、热更新、生产容量及完整 G0–G5 仍未完成。


## 2026-10-15 本地 Kubernetes / Istio 首次手工验证（历史记录）

环境为 `kind-kind`，单节点 Kubernetes **1.22.17**，Istio 控制面和测试网关均为 **1.13.5**。独立命名空间为 `metering-wasm-verify`，不更新原 `istio-system` 网关 Deployment 或业务 EnvoyFilter。Observer、测试网关、合成鉴权/模型 fixture 在 Kubernetes 中运行；Kafka、Consumer、Doris 复用既有本地 Compose 实例，因此本次不宣称这些基础设施已迁入 Kubernetes，也不代表真实 Auth 或生产容量验收。

### 发现并修复的部署问题

1. 原流程启动后给 Pod 添加 `metering-instance=UID` 标签，但 Istio 1.13 的代理启动标签快照没有该字段，过滤器未命中。移除临时标签后，以 `match.proxy.metadata.NAME/NAMESPACE` 精确匹配实际 Pod，成功下发并加载插件；错误 Pod 名称不插入该过滤器，业务仍返回 200，恢复正确匹配后插件重新出现。渲染器新增必填 `--gateway-pod-name` 与可选 `--gateway-namespace`（默认 `istio-system`）；UID 仍使用 Kubernetes 实际值。
2. 默认 gRPC authority 取集群名，Istio `outbound|...` 名称含竖线，合成鉴权出现 403、Observer 流断开。合成 ext_authz 显式指定有效服务 DNS；插件在保持原集群名的同时，将 Istio 集群的 authority 设置为 `服务DNS:端口`。原生本地集群名保持原值，TLS/SNI 不变。字段行为依据[固定 Envoy gRPC 定义](https://github.com/envoyproxy/envoy/blob/e2e40d8d667e1b7c752d27980307f22d9f73e9ee/api/envoy/config/core/v3/grpc_service.proto)。

下发配置后先确认实际代理已经收敛到目标 Wasm 摘要和 enabled 状态，再发送验收请求；`kubectl apply` 返回成功本身不能代替 XDS 收敛检查。

### 实际结果

| 项目 | 结果 |
| --- | --- |
| 服务部署 | Observer 2/2、fixture 1/1、测试网关 1/1 可用；四个 Pod 全部 Ready，容器重启次数均为 0 |
| 网关镜像 | 原始 `docker.io/istio/proxyv2:1.13.5`，未加入 Wasm 文件或文件挂载 |
| 下载与多副本 | 两个 Observer 镜像内 Wasm 摘要一致；从带 sidecar 的 fixture 下载所得摘要相同，网关原生远程下载成功，无 fetch failure |
| 网格传输 | Observer 入站 PeerAuthentication 为 STRICT；9093 HTTP 下载和 9090 gRPC 都可用，gRPC 集群使用 HTTP/2，连接由 Istio mTLS 传输 |
| 实际过滤器 | config_dump 中顺序为 ext_authz → gateway-observer Wasm → router，code.remote 的 URL、HTTP 集群和 SHA-256 与发布产物一致 |
| 请求与入库 | JSON、SSE、SSE 缺 usage 均 HTTP 200，每请求两条事件实际进入 Doris；complete，正常输入 10/输出 4，unknown 输入/输出为 NULL、usage_eligible=0 |
| 实例身份 | gateway_instance_id 为测试网关实际 Pod UID；三个用例的 producer_id 分别落在两个 Kubernetes Observer Pod UID 上，未使用 Compose Observer |
| 匹配隔离 | 去除后加标签仍正常匹配；错误 NAME 不安装过滤器，恢复正确 NAME 后重新加载 |
| 原网关 | 原 Pod `istio-ingressgateway-656ccc4f69-ggq9j` UID 始终为 `59100d69-0dec-4629-b44d-31a8f9579344`，重启次数前后均为 13 |
| 本地回归 | `make test build wasm` 通过：29 项 Python 测试、主模块/插件竞态测试、新增 gRPC authority 协议测试、构建及 ABI 检查；`GOFLAGS='-count=1' make local-test` 再次通过，273.412 秒，含四类下载故障与恢复 |

| 用例 | logical_request_id | 用量状态 |
| --- | --- | --- |
| json | `194de6ad-d43d-4616-b899-2fc9940312c4` | known |
| sse | `3f4f9bae-f63b-44c0-9873-9785cd304851` | known |
| unknown | `3d51d592-d5f8-42b5-a097-e8ce2931b42d` | unknown |

本次 Wasm SHA-256 为 `c67679d6d16ca029a70fd42d6565b67530295131a2ea9925e4e7dd9fe46e34e2`。

Observer 本地验证镜像为 `metering-observer:wasm-k8s-verify`，镜像 ID 为 `sha256:503fa9db35238385240266fb4581e37c1c38136b78a45b6279c008d80a43fbea`（本地镜像 ID，不是已推送的仓库 digest）。

服务镜像通过 `kind load docker-image` 导入节点，没有推送到外部仓库。

首次手工验证的清单、config_dump、匹配检查和请求结果保存在已忽略的 `.tmp/k8s-wasm-verify/`。该批临时资源由后续自动用例替换，新的执行及清理方式见[测试用例](../collection-testing.md#kubernetes-端到端测试)。

`istioctl analyze` 没有 Warning/Error，仅健康端口命名的 IST0118 Info；这些探针与服务访问均正常。合成鉴权和模型不能代替真实 Auth/模型验证，生产网络与安全策略、性能/容量、崩溃恢复、热更新和完整 G0–G5 仍需另验。

## 2026-10-15 自动用例 K8S-WASM-001：独立 Kubernetes Consumer

将上述实际部署整理为[可重复测试用例](../collection-testing.md#kubernetes-端到端测试)，提供 `make k8s-test`、`make k8s-clean` 和独立清理脚本。

Kubernetes 运行 Observer 两副本、Consumer、fixture 和原始 Istio 测试网关；只有 Kafka、Doris 复用本地 Compose。

每次创建独立的 `llm-metering-k8s-<run-id>` topic / 消费组，3 分区、24 小时保留期，Compose Consumer 不参与消费。

服务入口原先拒绝所有非默认 topic，现改为校验合法 Kafka 名称；生产样例仍使用 `llm-metering-events`，Observer / Consumer 配置必须一致。没有事件协议或数据库迁移变更。

kind 出口经过 SNAT，不能用 broker 所见 HOST 识别 Pod；通过实际停止 / 恢复 Kubernetes Consumer 核验消费组归属。空分区允许没有 committed offset，不将其误判为消费失败。

| 检查 | 实际结果 |
| --- | --- |
| `make local-infra-up` | 仅启动共享 Kafka / Doris 并应用既有本地迁移；无需启动 Compose Consumer 等应用服务 |
| 自动部署 | 5 个 Pod 全部 Ready、容器重启为 0；网关仍使用 `docker.io/istio/proxyv2:1.13.5`，无 Wasm 挂载 |
| 远程 Wasm / mTLS | 两个 Observer 镜像内文件与 fixture 通过 STRICT mTLS 下载的摘要一致；网关已激活配置收敛后再发请求 |
| JSON / SSE / unknown | 三个请求均 200，Doris 各有两条事件；正常用量 10 / 4，缺 usage 为 unknown / NULL，身份及 Kafka topic 均归属于本次 Kubernetes 测试 |
| Consumer 消费提交 | 对应独立消费组提交 6 条记录，三个分区无积压，Doris 分区起点和批次回执可见 |
| Consumer 归属与恢复 | Kubernetes Consumer 缩容至 0 时消费组为 Empty / 0 成员；恢复至 1 时为 Stable / 1 成员，原消费位点保持，Consumer Ready |
| 清理及幂等 | `make k8s-clean` 实际删除测试 namespace / topic / group；第二次执行成功。共享 Kafka / Doris 容器及数据卷、默认 topic / group、原网关保持，6 条 Doris 验证事件仍可查询 |
| `make test` | 38 项 Python 测试、契约校验、主模块及独立插件 Go 竞态测试通过；覆盖清理保护、重入清理、数据来源、unknown 与空分区边界 |
| `make build wasm` | Observer / Consumer / fixture、TinyGo Wasm 及 ABI 检查通过 |
| `GOFLAGS='-count=1' make local-test` | 全部通过，279.547 秒，包含四类原生 Wasm 下载故障与恢复 |

首次完整自动运行 ID 为 `4ba5854f8b82`；结果在 `.tmp/k8s-collection/kind-kind/metering-wasm-verify/4ba5854f8b82/result.json`。

清理前后核对保存在 `.tmp/k8s-cleanup-check.json`，本次清理没有删除共享数据库内的测试历史。

清理后 `make k8s-test` 再次完整通过，运行 ID 为 `5e2726078a5b`，结果保存在对应目录。该次资源保留在 `metering-wasm-verify`；当前 Consumer Pod 为 `metering-consumer-f5c49bc7d-zc44s`，UID 为 `f6f69c36-143d-441f-b5b6-4be478fe35d0`。

5 个 Pod 均 Ready、重启为 0；原网关 UID / 重启次数保持不变。

| 场景 | logical_request_id | 用量 |
| --- | --- | --- |
| JSON | `02a9e4e6-99d3-4689-b37f-3931744d5beb` | known，10 / 4 |
| SSE | `95ffb9ea-f143-4468-8cfc-99b77a309992` | known，10 / 4 |
| 缺 usage | `acc9bef3-084c-43d7-a1d6-d5d906dd0139` | unknown，NULL / NULL |

Wasm 摘要仍为 `c67679d6d16ca029a70fd42d6565b67530295131a2ea9925e4e7dd9fe46e34e2`。本用例使用合成鉴权 / 模型、明文外部 Kafka 和本地 Doris root 空密码；真实认证、生产网络和容量、完整 G0–G5 仍需单独验收。

## 2026-10-15 入口仅按 POST 与精确路径过滤

新增 `route_name: "*"`：全局及规则启用时，任意路由名或路由属性缺失的 `POST /v1/chat/completions` 均进入有界采集流程，其它方法与路径忽略。路径去掉查询串后精确比较，尾斜杠、子路径和不同路径不命中。

事件沿用配置规则名 `*`；service_id / adapter_id 仍取自配置。Observer / Consumer 精确接纳 `*` 与服务组合，同时保留旧 `llm-chat` 登记，事件结构及数据库迁移不变。

| 检查 | 实际结果 |
| --- | --- |
| `make test build wasm` | 46 项 Python 测试、主模块 / 插件 Go 竞态测试、构建及 TinyGo ABI 检查通过；新增规则匹配、无路由属性时发送 Start、忽略请求无 gRPC 调用及正文不变测试 |
| 规则兼容 | 精确路由名仍按原方式匹配；全局 / 规则关闭仍忽略，前序禁用规则不会被后续通配规则绕过 |
| Compose 真实入口 | 移除实际 Envoy Route 的 name 和计量 metadata，JSON / SSE / unknown 仍各产生两条事件并进入 Doris，事件 route_name 为 `*` |
| `GOFLAGS='-count=1' make local-test` | 全部通过，278.517 秒；8 类方法 / 路径反例不增加 selected 计数、不产生事件，其余正文边界、Consumer 恢复及四类 Wasm 下载故障 / 恢复回归通过 |
| `make k8s-test` | 完整通过，5 个 Pod Ready、无重启；实际路由名为 `synthetic-model-route`，未注入计量路由 metadata，三个正例成功入库；JSON 正例附查询串 |
| Kubernetes 忽略验证 | GET / HEAD / OPTIONS / PUT 访问目标路径、POST 访问 embeddings / 尾斜杠 / 子路径、GET 健康检查共 8 个请求，selected 计数 `3 → 3`，Doris 事件为 0 |
| 独立 Consumer | Kubernetes Consumer 消费组提交 6 条事件；缩容至 0 时 Empty / 0 成员，恢复至 1 时 Stable / 1 成员且位点保持，未复用 Compose Consumer |
| 原网关 | `istio-system` 原网关 Pod 名称、UID 和重启次数保持不变 |

Kubernetes 运行 ID 为 `b67af2b4169c`；正例、反例、已激活配置、消费位点与镜像版本保存在 `.tmp/k8s-collection/kind-kind/metering-wasm-verify/b67af2b4169c/`。

镜像版本按当前 Git commit 解析为 `84028685dbf8`；Wasm SHA-256 为 `e82dba1f86e859e6af8a68430d738be5468ec8e6cbde088ec51c5a63ad86404e`，`make manifest` 已更新本地产物清单。

| 场景 | logical_request_id | 用量 |
| --- | --- | --- |
| JSON（附查询串） | `9aca5517-f94b-440a-bc48-352f33ea1782` | known，10 / 4 |
| SSE | `7e7ba43d-957f-47fc-b5d6-b51347e0516b` | known，10 / 4 |
| 缺 usage | `139969e0-1c18-4868-bf9a-5bc1819bfa75` | unknown，NULL / NULL |

本次测试资源保持运行，清理仍使用 `make k8s-clean`。上述仅为本地合成验证，不代替生产 G0–G5 验收。

## 2026-10-15 route_name 作为辅助诊断字段

本节为当时的实现与验收结果；上一节记录通配入口的最初版本。入口继续仅按 `POST` 与去掉查询串后的精确路径 `/v1/chat/completions` 筛选，配置 `route_name: "*"` 仅控制选择。

事件记录请求头阶段实际可读的 Envoy 路由名，缺失、无效或超长时用 `unknown`；计量 metadata 不冒充实际路由。路由快照在请求内不变，不参与客户归属、服务接纳、稳定身份比较或价格选择。

Observer / Consumer 改用 `accepted_service_ids`，兼容旧 `accepted_routes` 中的 service_id，新旧清单不能同时配置。

新身份摘要排除 route_name；006 migration、Consumer 跨日期冲突查询和启动 / 周期审计统一从九个类型化身份字段比较新旧记录，不直接比较不同版本的旧摘要，不回填原始事件或自动清除持久冲突标记。同一 event_id 的不同内容仍保留冲突。

已有部署先暂停旧 Consumer、执行 006，再升级 Consumer / Observer 和 Wasm；本地共享 Doris 已应用 006。

| 检查 | 实际结果 |
| --- | --- |
| 契约 / 单元 / 竞态 | `make test` 通过，47 项 Python 测试；新增诊断路由、服务准入及历史通配值接纳测试。后续契约校验也核对 Go / SQL 的身份字段顺序，Python 全量复验通过 |
| 构建与 ABI | Observer / Consumer / fixture 构建通过，`make wasm` 的 ABI 检查通过；Proto 使用原固定工具重新生成，wire 字段不变，`make manifest` 已刷新 |
| Compose 真实链路 | `GOFLAGS='-count=1' make local-test` 通过，耗时 293.156s；含三个采集场景、八个忽略反例、重放 / 冲突、Consumer 攒批 / 再均衡 / 退出恢复、黑洞、请求改写边界与四种下载失败恢复 |
| 新旧身份兼容 | 真实 Doris 中混合旧路由或历史 `*` 的旧摘要与新 unknown 路由事件，两个请求视图均无身份冲突；重放不增行。专项复验在混合记录写入后启动真实 Consumer，其启动审计不产生错误持久冲突；客户变化及同事件路由内容变化仍冲突 |
| Kubernetes 实际部署 | `make k8s-test` 通过，Kubernetes 1.22.17 / Istio 1.13.5，原始 Istio 网关镜像从 Observer 下载 Wasm；两个 Observer、独立 Consumer 和 fixture 在 Kubernetes，Kafka / Doris 复用 Compose |
| Kubernetes 数据 | JSON / SSE 均 known，输入 10、输出 4；缺 usage 保持 unknown、NULL / NULL。三个请求各两条事件；当前请求头阶段路由属性未读到，均记录 unknown。八个忽略请求 selected 计数不变、Doris 事件为 0 |
| Kubernetes Consumer 归属 | 独立 topic/group `llm-metering-k8s-03888bc89ca7`，提交事件合计 6；缩容后 Empty / 0 成员，恢复后 Stable / 1 成员。最终 5 个 Pod 全就绪、0 次重启；原 istio-system 网关未改变 |

本次测试镜像版本为 `84028685dbf8`；Wasm SHA-256 为 `c63cf60efb6bd07c29a4e45676acac1f913179fb872a9d49fa19a75e75434636`。

Kubernetes 证据保存在 `.tmp/k8s-collection/kind-kind/metering-wasm-verify/03888bc89ca7/result.json`，资源保留供检查，清理使用 `make k8s-clean`。本节证明本地合成链路，生产 G0–G5 仍须独立验收。

## 2026-10-16 Host / Bearer 归属接口与唯一事件模型

本节为当前契约的实现及本地验收结果，对应[实现计划](../archive/implementation/host-service-provider-implementation.md)的 P0–P7。

删除应用字段、静态服务上报和身份元数据读取，不保留旧消息/配置兼容分支。Wasm 只临时发送入口 authority 和指定 Authorization: Bearer token；Observer 固定集群/环境，调用两个类型明确的 resolver。

当前合法输入均立即返回 lookup_not_implemented，不连接 PG、不构造第三方 HTTP 客户端，不做缓存、重试或假成功归属；URI 空/非空均不启用网络调用。

| 验证 | 实际结果 |
| --- | --- |
| `make test` | 契约检查、52 项 Python 测试、主模块和独立插件 Go 竞态测试通过；覆盖 Host 规范化、Bearer/重复头、非法输入跳过查询、独立失败、半成功拒绝、快照和凭据清理 |
| 构建 / ABI / 生成 | `make build wasm` 通过；固定 protoc 29.3、protoc-gen-go 1.36.5、protoc-gen-go-grpc 1.5.1 再生成内容不变；最终 `make manifest` 与全部产物摘要一致 |
| 完整 Compose 链路 | `GOFLAGS='-count=1' make local-test` 全部通过，333.724s；覆盖 JSON/SSE/unknown、八类忽略请求、重放/跨日期与归属冲突、黑洞、确认丢失、正文边界、Consumer 攒批/再均衡/恢复、四类下载故障及恢复 |
| 输入及隐私专项 | 实际旧版 Envoy 拒绝重复 Authorization 的采集身份，业务仍返回 200；六类输入各产生两条事件。独立 Kafka reader 核对全部 12 条记录的 key/value，Doris event_json 和 Observer/Consumer/网关/fixture 日志未包含本次随机合成哨兵 token；拒收诊断不保存敏感/已删除字段另有 Consumer 单元测试 |
| 成功归属与隔离 | 只在单元测试注入成功 resolver；服务/客户失败互不清除对方。Consumer 实际合成事件覆盖客户、供应商和环境快照冲突及启动巡检；空服务清单允许合法未知服务质量事件，已映射未登记服务仍拒收 |
| 汇总参考 SQL | 用新契约合成 Kafka 事件在 Doris 4.1.3 执行日/月准备与发布模板；验证集群/环境/供应商分组、未知服务空串键桶、未知客户排除、未知用量 NULL 和服务上报零。没有实现 Worker 或第三方 API，不将此项描述为真实客户归属或发布状态协议验收 |
| Kubernetes 实际部署 | K8S-WASM-001 在 Kubernetes 1.22.17 / Istio 1.13.5 通过；两 Observer、独立 Consumer、fixture 与原始 Istio 网关共 5 Pod Ready，重启为 0；STRICT mTLS 下远程下载与 gRPC 采集成功 |
| Kubernetes 数据与消费 | 三个请求各两条事件，共 6 条；cluster_name=kind、deployment_environment=test、request_host=wasm-verify.local，两类状态均 lookup_not_implemented。四项 ID 和两个映射版本均 NULL，identity_status=invalid、usage_eligible=0，正常用量仍为 10/4；缺 usage 为 NULL/unknown |
| Kubernetes 隔离与恢复 | 专属 topic/group `llm-metering-k8s-cb5990b85930`，专属库 `metering_k8s_cb5990b85930`；3 个分区起点与批次凭据可见，已提交 6 条事件。缩容 Kubernetes Consumer 后组成员为 0，恢复后为 1，位点保持；Compose Consumer 不参与本次消费 |
| 入口 / 原网关 | 八个忽略请求 selected 保持 3→3，Doris 事件为 0；原 istio-system 网关 Pod 身份和重启次数保持不变 |
| 清理及数据保留 | `make k8s-clean` 实际执行两次均成功；测试 namespace、topic/group 已不存在，共享 Compose 全部服务继续运行；保留本次 Doris 6 条事件。原共享 metering 库仍为旧结构、287 条历史事件，未原地改表或接入新事件 |

Kubernetes 运行 ID：`cb5990b85930`。镜像由当前工作区构建，tag 按 HEAD 解析为 `d02a46c6c97a`，Wasm SHA-256 为 `c4b0ae3e6fd24f5db2a2b69771e6e5cbd2e095b573ab118347a50bc9d046f6bb`。

| 镜像 | 实际本地镜像 ID |
| --- | --- |
| metering-observer:d02a46c6c97a | sha256:c534196c1b8d6625cb08d0285128a0258454583a2697552d56a47b70d5852226 |
| metering-consumer:d02a46c6c97a | sha256:4af1f6163c27fe10a9a403b1083a5fe92c527b7155b26e4cd7b489b85839f6ba |
| metering-fixture:d02a46c6c97a | sha256:aec65a7b1b05ea796c86a722103a80470a799ce8e6fac4b11054dacf7d420d70 |

| 场景 | logical_request_id | 观察用量 |
| --- | --- | --- |
| json | `10e46fff-43eb-4b55-a400-a35955e06b0f` | known，10 / 4 |
| sse | `936912c8-0b44-431a-8123-8102c2a96cc1` | known，10 / 4 |
| unknown | `676405bb-7bc0-45ea-826e-39629cfe66db` | unknown，None / None |

本地诊断在 `.tmp/identity-final-make-test.log`、`.tmp/identity-final-local-test.log`、`.tmp/identity-k8s-final-test.log`；Kubernetes 结构化证据在 `.tmp/k8s-collection/kind-kind/metering-wasm-verify/cb5990b85930/`，清理核对在 `.tmp/identity-k8s-cleanup-check.json`。

这些目录不提交，不含原始密钥；本文保留必要摘要及请求 ID。

该轮只验证了接口的占位实现、采集模型和本地合成请求链路。真实第三方请求/响应、鉴权、异步执行/缓存及外部联调尚未实现；真实 Auth、汇总 Worker、查询 API、生产容量与完整 G0–G5 仍须各自实施及验收。

## 2026-10-16 Doris 字段注释与表职责文档

当前模型补齐 12 张实体表的表用途注释和 211 个字段注释，以及 7 个逻辑视图的 299 个字段注释。[数据库表与字段文档](../doris-database-schema.md)为每个对象单列作用、写入者、读取者、粒度、键、关系、保留及实现状态；未来 Worker 与查询能力明确标记未实现。

001/002/004/005/006 包含新注释，007 仅同步已有当前模型的元数据；本地和 Kubernetes 初始化链纳入 007，使用 utf8mb4 保留中文注释。

| 检查 | 实际结果 |
| --- | --- |
| 目标库 | 仅更新 metering_development；原 metering 及历史 metering_k8s_* 的列结构、默认值、键和注释元数据与更新前一致 |
| 注释覆盖 | information_schema 核对实体表用途 12/12、实体字段 211/211、视图字段 299/299，均非空 |
| 空库初始化 | 在项目专属临时库执行完整初始化及 007；类型、可空性、默认值、字段顺序和键标识与原当前模型一致，全部视图可查询 |
| 重复执行 | 临时库载入合成样本后重复执行 007，两次核对实体与视图完整数据相同；现有开发库重复更新后稳定业务字段及结构相同 |
| 在线审计说明 | 当前 Consumer 补偿巡检持续刷新 request_conflict_ids.detected_at 和 summary_dirty_notifications.created_at。在线数据核对排除这两个后台审计时间；独立临时库则核对完整数据，未为测试停止 Consumer |
| 查询与文档 | 仓库所有视图 SELECT 与注释前逐一核对相同；文档由 SQL 注释与实时编译元数据生成，再生成内容一致；007 可由生成器复现 |
| 采集冒烟 | 注释更新后 JSON、SSE、缺 usage 请求均 HTTP 200，各入库两事件，共 6 条；正常用量仍 known、10/4，缺 usage 仍 unknown、NULL/NULL，身份占位仍 invalid、usage_eligible=0 |
| 静态检查 | make test：61 项 Python 测试、契约校验、主模块与独立插件 Go 竞态测试通过；文档链接和 git diff --check 通过 |
| 清理 | 本次 metering_comments_verify_* 临时验证库已删除；开发数据及已有历史验证库保留 |

注释覆盖与元数据/数据摘要记录在 `.tmp/doris-comments-verification/`。本次未改变采集事件、消费提交屏障、字段类型、唯一键、分区或视图查询口径；未重新执行完整 Kubernetes 部署或生产 G0–G5，本次实际数据库验证使用既有本地 Doris 4.1.3。

## 2026-10-19：HTTPS 归属查询、环境枚举与名称快照

本次实现 [归属接口计划](../archive/implementation/host-service-provider-implementation.md) 的 HTTP 与名称增量。

配置非空 HTTPS URI 后，以 `x-remote-data` 独立凭据调用两个 POST JSON 接口；空 URI 保持 `lookup_not_implemented`。环境统一为 `prd/stg/dev`，不增加旧枚举别名。

三个名称为 UTF-8、最多 512 字节，与 ID 一同冻结为请求快照；失败侧显式为 null。

### 实现与故障边界

- 两类解析并行共享截止时间，默认 200 ms；默认最多同时处理 64 个请求，不排队。每个接口默认独立限速 1000 次/秒，响应头和正文各限 8192 字节。禁用环境代理、重定向和自动重试，使用验证证书的 HTTPS；凭据只通过环境变量/Secret 注入。
- Start 和 End 进度 ACK 不等待外部查询。End 先确认接收，归属冻结并输出事件后再发送 CloseStream ACK，避免网关提前取消查询。测试覆盖慢查询时 ACK 仍及时、并发满载立即降级、客户查询成功不被服务查询超时清除，以及 token 释放。
- `service_name`、`provider_name`、`customer_name` 同时进入 Kafka 事件、Doris 独立列和 `event_json`。名称改变影响 `payload_hash`，不改变稳定 `identity_hash` 或两类映射版本；跨事件名称不一致通过独立名称元组比较被隔离。名称不加入日/月汇总分组。
- 新库通过 001 等初始化定义取得名称列和视图；已有当前开发库由 008 添加缺失列并重建视图，再执行 007 更新注释。迁移可由 `scripts/doris_schema.py name-migration` 重现；本地脚本按实际缺失列执行，支持部分加列后重入，不删除或回填原始记录。

### 验证结果

| 验证 | 结果与边界 |
| --- | --- |
| `make test` | 71 项 Python 检查、契约/样例/摘要及 SQL/数据库字典检查、主模块和独立插件 Go 竞态测试通过 |
| `make build wasm` | Observer、Consumer、fixture 构建及 Wasm ABI 检查通过；Wasm SHA-256 为 `c4b0ae3e6fd24f5db2a2b69771e6e5cbd2e095b573ab118347a50bc9d046f6bb` |
| HTTP 适配测试 | 覆盖自签名证书拒绝、私有 CA 信任、认证请求头、原始 token 保真、404 错误体校验、401/403/5xx、429、歧义、畸形/超长/重复字段响应、超时、重定向禁止及本地限流不发送请求 |
| `GOFLAGS='-count=1' make local-test` | 完整集成测试通过，356.729 秒；覆盖 JSON/SSE、未知用量、重放与冲突、位点屏障/恢复/重平衡、SQL 汇总、改写边界及 Wasm 下载故障恢复 |
| 名称真实链路 | `TestHTTPNamesThroughKafkaToDoris` 使用合成 HTTPS 目录和真实 Observer gRPC → Kafka → 运行中 Consumer → Doris；逐字核对 Kafka 消息、独立列、event_json 及请求/用量视图中的中文名称；新请求保存新名称，旧请求仍返回旧名称 |
| 名称冲突 | Doris 请求视图、Consumer 冲突标记和有效用量过滤均覆盖名称不一致；稳定身份相同也不能绕过名称快照一致性检查 |
| 新库初始化 | 随机隔离库 `metering_names_init_f1087e22ce9f` 完整执行 001 → 002 → 004 → 005 → 006 → 007，名称列及全部依赖视图正常，检查后删除该测试库 |
| 当前开发库 | `metering_development` 已更新；12 张表共 214 个字段、7 个视图共 318 个字段，名称列/投影合计 21 个；121 条旧事件的三个名称仍均为 NULL，未回填或重写旧 event_json。legacy metering 及既有历史 Kubernetes 库未做结构变更 |
| `make k8s-test` | Kubernetes 1.22.17 / Istio 1.13.5 隔离验证通过，运行 ID `f2bafd6156ee`；JSON/SSE 用量 10/4，缺失用量保持 unknown/NULL，环境 stg；两个 Observer、独立 Consumer 及恢复场景通过，现有网关未修改 |
| `make k8s-clean` | 删除本次 metering-wasm-verify 命名空间及专属 topic/group `llm-metering-k8s-f2bafd6156ee`，保留共享 Compose、数据卷和 Doris 验证记录 |
| 文档与迁移 | 007/008 可由生成器重现，实际开发库元数据与数据库字典一致，`git diff --check` 通过 |

Kubernetes 诊断保存在本地忽略目录 `.tmp/k8s-collection/kind-kind/metering-wasm-verify/f2bafd6156ee/`；结果为 passed。

镜像 tag 为 `57094905bbc8`，Observer 镜像 ID 为 `sha256:bb1ded7da02b5d2af1710d69719cdef659f20cf0b15f8aa81326a95343715f38`，Consumer 为 `sha256:314ee7aea818588849500d22693aa4238d51cbeafb52ffe8f1c4d9c0ccc96d43`。

本地正常配置的两个 URI 仍为空，保持未知归属；已知名称链路通过合成 HTTPS 目录验证。尚未提供真实第三方地址、凭据和生产配额；上述结果不代表真实目录数据、生产 TLS/权限/容量或完整 G0–G5 已验收。

真实 Auth、usage-worker 和统计 HTTP API 仍不在本次交付范围。名称历史与 365 个 UTC 请求日期的明细共用保留期，日/月汇总不额外保存名称历史。

## 2026-10-19：HTTP 兼容、运行镜像 CA 与取消收尾修复

本次在既有实现上同时支持 HTTP 和 HTTPS。HTTP 不读取 ca_file；HTTPS 继续校验证书和主机名，并使用 Observer 运行镜像内的系统 CA bundle 及可选附加 CA。

两种协议均保留 x-remote-data 认证、大小限制和独立限速，不使用环境代理、不跟随重定向、不自动重试或降级。

已接纳查询从取得并发额度时开始使用独立共享截止时间，观察流取消或超时不重置该时间。协调器收集两侧独立结果，截止时保留已提交的成功侧，仅尚未返回结果的接口为 lookup_timeout；迟到结果不改写冻结快照。

底层任务退出后才释放并发额度，客户任务返回后清理其 token。退出路径只定稿一次；End ACK 失败或超时仍保留已校验的 End 和请求结束时间。

| 验证 | 本次结果与边界 |
| --- | --- |
| `GOFLAGS=-count=1 make test` | 契约检查、71 项 Python 检查、主模块和独立插件 Go 竞态测试全部通过；HTTP/TLS 本地 socket 测试在获得权限后于沙箱外完成 |
| 取消与资源回归 | bufconn 覆盖两种单侧成功、取消后双方成功、双方超时及观察截止早于查询截止；另验证已取消父上下文的 20 次竞争、迟到 resolver 不阻塞收尾、不提前释放额度、不改写快照，且 token 清理无竞态 |
| ACK 回归 | End ACK 写入失败、取消和 ACK 超时均只定稿一次，保留有效 End 和相同名称快照；观察异常不会恢复为有效用量 |
| HTTP/TLS 回归 | 两类 HTTP 查询及认证通过，HTTP 忽略不存在的 CA 文件；独立进程验证 ca_file 为空时的系统信任路径，并覆盖附加 CA、主机名不匹配、重定向禁止及响应正文超时分类 |
| `make build wasm` | Observer、Consumer、fixture 构建及 Wasm ABI 检查通过 |
| 实际运行镜像 | `metering-observer:lookup-fixes` 构建通过；以镜像默认非 root 用户、禁用网络运行 `TestSystemTrustHelper` 的 roots 模式，确认实际 CA bundle 可读且系统根证书池非空 |
| `GOFLAGS=-count=1 make local-test` | 全量真实集成测试通过，392.385 秒；覆盖业务采集、消费恢复、冲突、位点屏障及 Wasm 下载故障恢复 |
| 两种协议的名称链路 | `TestHTTPNamesThroughKafkaToDoris/http` 和 `/https` 均通过；分别验证 Observer gRPC → Kafka → 运行中 Consumer → Doris，核对事件、独立列、event_json 和视图中的名称，保持旧请求的历史名称 |
| 数据库字典 | 刷新本地栈时保留数据卷，仅更新当前开发库注释和视图；只读核对 metering_development 元数据与生成的字典完全一致，结构仍为 12 表 / 214 列、7 视图 / 318 列 |

上述查询收尾保证限于 Observer 正常运行期间。HTTP 的传输保护由部署链路提供；本次使用合成归属服务，未验收真实第三方、进程退出持久化或生产 G0–G5，不扩大 Kafka 投递和 Doris 可见性保证。

## 2026-10-20：Wasm Host 白名单与下游准入简化

采集范围统一由 Wasm 顶层 accepted_request_hosts 决定，支持精确 DNS 域名、*.example.com 与 *。后缀通配包含任意层级子域名，不含根域名；* 仅接纳合法 DNS Host。

请求只读取 :authority，转小写并去端口与末尾点，不使用转发头。名单缺省或为空时不采集；最多 1024 项，且整体配置受 64 KiB 上限约束，Go 运行时和 Python 发布校验均验证边界、非法规则及规范化后的重复项。

Host 无效或未匹配时，在提取凭据、分配正文改写资源及建立观察流之前直接透传。指标仅使用 requests_ignored_invalid_host 与 requests_ignored_host 固定原因，不增加域名标签。

Observer / Consumer 已移除服务 ID 和 Host 白名单，保留配置版本、协议与字段状态一致性校验；历史空 Host/invalid_host 诊断契约继续有效。

| 验证 | 本次结果与边界 |
| --- | --- |
| 无缓存全量单元检查 | GOFLAGS=-count=1 make test 通过：6 份事件契约样例、72 项 Python 测试、主模块及独立插件 Go 竞态测试全部通过；补充整体配置大小边界后，配置包竞态和全部 72 项 Python 测试再次通过 |
| Wasm 入口回归 | 覆盖精确匹配、多级子域名、根域名和相似后缀排除、全量通配、空名单、缺失/无效 Host、非法配置及伪造转发头；未匹配请求头与正文不变，不建立观察流，观察和改写资源额度均为零 |
| 下游回归 | 新服务 ID 无需登记即可接纳；符合契约的历史空 Host 诊断仍可入库；旧名单字段被严格配置解析拒绝，配置版本和敏感字段校验仍生效 |
| 构建与 ABI | Observer、Consumer、fixture 构建完成；TinyGo 获得缓存写权限后构建通过，ABI/gRPC hostcall 检查通过，无 socket imports |
| 本地完整集成 | GOFLAGS=-count=1 make local-test 执行 425.368 秒；仅新增 Host 用例因测试预期错误失败，其他场景全部通过，包括 JSON/SSE、未知用量、Stream Load 确认丢失、Kafka 黑洞、正文边界/超时、重平衡/重放、凭据保护、HTTP/HTTPS 名称入库、冲突隔离及 Wasm 下载故障恢复 |
| Host 用例复测 | 修正测试预期后，go test -count=1 -tags=integration -v ./tests/integration -run '^TestWasmHostAllowlist$' 通过，48.554 秒；生产实现未因该测试失败而修改。未匹配的流式请求保留 fixture 原有 422 响应，普通 JSON 请求保留 200，二者正文摘要均不变；精确域名和多级子域名产生两类事件，未匹配及非法 Host 无采集事件 |
| 渲染与分发 | 本地渲染配置已加载 Host 名单，Observer / Consumer 运行配置无名单字段；分发包和 Kubernetes 配置生成测试通过；Kubernetes 联调渲染登记 wasm-verify.local。本次未重新生成完整离线镜像包或部署生产 |

本地 Wasm SHA-256：68348666ff79b37dbefc1e924eb86ee9041faf55a5543f66cceace74b4fa3ed2。联调保留原 Kafka/Doris 数据卷，使用 metering_development，不改 Kafka 事件或 Doris 表结构。

历史验证段落中的服务白名单描述仅表示当时行为，当前以本节及组件运行说明为准；生产 G0–G5、容量和真实第三方仍未验收。

## 2026-10-20：离线目标 Host 参数与非 ASCII 准入修复

离线打包新增必填、可重复的 --accepted-request-host。参数完整替换示例 Host 名单，校验并规范化后写入每个目标 Pod 的关闭态与启用态 EnvoyFilter，同时保存到 manifest.json 和包内 README。

省略、空值、非法/重复模式或超限均拒绝打包；校验在集群发现、镜像构建及导出之前执行。显式 * 仍受合法 DNS Host 限制。README 与组件说明已同步必填参数和 Shell 通配符引号示例。

请求 authority 在共享 Normalize 中先验证 ASCII，再执行端口处理和小写转换，避免 Kelvin 符号 K 被折叠成 k 后通过准入。Python 模式规范化同样在小写转换前验证原始输入为 ASCII，避免打包 CLI 直接调用规范化函数时绕过校验。

ASCII 大小写、合法端口、末尾根点及已编码 Punycode 的既有行为保留。

| 验证 | 本次结果与边界 |
| --- | --- |
| 无缓存全量检查 | GOFLAGS=-count=1 make test 通过：74 项 Python 测试、事件契约检查、主模块和独立插件 Go 竞态测试均通过；需要临时 HTTP/TLS 端口的测试获得权限后完成 |
| 打包配置回归 | 两个目标 Pod、关闭/启用共四份最终 EnvoyFilter 均包含规范化后的自定义域名和后缀模式，且无默认 .example.invalid 名单；manifest 与包内 README 保存同一名单；显式 * 可用；缺失/非法/重复及超限名单不触发集群发现或镜像构建/导出 |
| 非 ASCII 回归 | 共享 Normalize 拒绝 Kelvin 符号、全角端口等非 ASCII 输入；插件模拟覆盖精确、后缀、全量名单，均不建立观察流，不改请求头或正文，观察/改写资源额度为零，记录固定 invalid_host 原因计数 |
| 构建与 ABI | make build wasm 通过；Observer、Consumer、fixture 与 TinyGo Wasm 构建成功，ABI/gRPC hostcall 校验通过，无 socket imports |
| 完整本地集成 | GOFLAGS=-count=1 make local-test 全部通过，437.568 秒；包含 JSON/SSE、未知用量、确认丢失、Kafka 黑洞、正文边界/超时、重平衡/重放、凭据保护、Host 筛选与透传、HTTP/HTTPS 名称快照、冲突隔离及 Wasm 下载故障恢复 |

本次 Wasm SHA-256：033c8e48f5b13893124d02854b6f5d81262fb1fc3816c4c51ad218e2f9a8eec9。本地栈已加载该产物，保留已有 Kafka/Doris 数据卷。

打包回归验证了清单实际渲染和包元数据逻辑，镜像导出阶段使用合成测试 archive；本次未重新导出完整离线镜像包，也未部署生产。需要按目标环境显式传入 Host 名单重新生成包；原有 G0–G5 生产验收边界不变。

## 2026-10-21：归属 API 响应包装、业务错误码与消息日志

两个归属接口的 HTTP 200 响应统一使用 responseCode、responseMsg、success、data。成功为字符串 "000000" 与 success=true，data 内沿用既有 ID/名称；unauthenticated、forbidden、not_found、ambiguous_mapping 使用 HTTP 200、success=false，data 可以为 null 或缺省。

HTTP 400、429、5xx 保留原处理，不兼容旧扁平成功响应。Kafka 事件、名称快照和 Doris 结构未变。

每次 HTTP 适配器查询在完成归属字段校验后输出一条 identity_lookup_response 日志；成功 INFO、失败 WARN，记录查询类型、HTTP 状态、业务码、远端成功标志、responseMsg 和最终分类。

消息不参与归属判断；当前凭据与客户 token 先脱敏，再按 UTF-8 边界限制为 1024 字节并转义控制字符。无有效包装时仅记录固定诊断，不打印原始异常、URL、请求体、data 或完整响应。

| 验证 | 本次结果与边界 |
| --- | --- |
| 无缓存全量检查 | GOFLAGS=-count=1 make test 通过：85 项 Python 测试、6 份事件契约样例、主模块和独立插件 Go 竞态测试均通过；HTTP/TLS 临时端口测试获得权限后完成 |
| 两接口响应边界 | 服务、客户均覆盖四类业务错误与 data 为 null/缺省，控制字段缺失/错类型/矛盾、非法 data、ID/名称长度边界、重复键、未知字段、非法编码、整包超限及旧扁平响应拒绝；补充旧 HTTP 404 + not_found 拒绝用例后再次通过归属包竞态测试 |
| 单侧失败与日志 | 真实 HTTP 合成接口验证四类业务错误不会清除另一侧的 ID/名称/版本；日志覆盖成功/失败级别、单次记录、缺省消息、重叠凭据脱敏、换行及控制字符转义、中文和跨截断边界的密钥处理；畸形响应和网络错误不回显原始内容 |
| 构建与文档 | make build wasm 通过；Observer、Consumer、fixture 与 Wasm ABI/gRPC hostcall 校验通过；归属接口文档的 6 份请求/响应 JSON 示例可解析，契约及 git diff --check 通过 |
| 首次本地全量运行 | 原消费组已有 Kafka 提交位点，但 metering_development 中缺少该组的可信起点及处理凭据，Consumer 报 watermark_untrusted 并暂停分区；JSON/SSE/未知用量等待入库超时后终止该次运行（156.378 秒），未重置位点或补造恢复事实 |
| 临时组完整本地集成 | 临时独立组就绪后，以 GOFLAGS=-count=1 make local-test 执行全量测试，451.185 秒全部通过；覆盖 JSON/SSE、重放与冲突、未知 Schema、Kafka 黑洞、正文边界/超时、批处理/重平衡/停机重放、凭据保护、Host 筛选、汇总 SQL、名称快照及 Wasm 下载恢复 |
| 新包装名称入库 | TestHTTPNamesThroughKafkaToDoris/http 与 /https 均通过，共 64.21 秒；三个名称在 Kafka、Doris 独立列、event_json 及查询视图一致，旧请求保留旧名称，responseCode/responseMsg 包装及合成凭据未进入事件；实际日志包含两类查询的成功 responseMsg |
| 验证收尾 | 监督脚本已停止临时 Consumer；只读核对临时组产生 24 个起点，原组仍无起点记录，未重置原组位点。原组恢复问题仍未解决，默认配置的完整联调不能据此宣称恢复 |

本次成功验证使用临时独立消费组 identity-envelope-validation-20261021，从 Kafka 当前保留起点消费到同一当前开发库；配置、日志与监督脚本仅写入 /tmp，未修改仓库内运行配置，原消费组位点保持不变。

原组的恢复元数据问题独立于本次 API 契约，未在本次工作中修复；既有 Kafka/Doris 数据卷保留。真实第三方目录及生产 G0–G5 未验收。

## 2026-10-21：日志背压与归属查询解耦

归属日志改为进程级有界队列：两个接口共享 256 条待写容量和单个后台写入协程。resolver 仅完成脱敏、截断、序列化及非阻塞入队，不等待 stderr；队列满时丢弃新日志，Observer /metrics 的 metering_lookup_logs_dropped_total 累计队列满丢失数。

后台只持有已处理日志文本和输出目标，不持有原始响应、token 或查询对象。进程退出不等待日志排空；正常成功和失败日志格式保持不变。

| 验证 | 本次结果与边界 |
| --- | --- |
| 阻塞 writer 与并发 | 归属包使用不监听端口的合成 Transport 和持续阻塞 writer，验证 HTTP 已成功后 resolver 不等待日志；64 次并发服务/客户查询在队列饱和时仍成功，仅一个写入协程进入 writer，测试缩小队列至 2 条并精确核对 62 次丢失；排队内容已脱敏，解除背压后同一协程恢复写入 |
| token 与查询额度 | Observer 使用真实 HTTP 合成目录、阻塞默认日志 writer、单一查询额度连续完成 300 次双侧归属；每次均保留 mapped 及名称，清理 token 并释放额度，队列满丢失数增加且可通过指标读取，不产生 lookup_timeout/lookup_overloaded |
| 无缓存全量检查 | GOFLAGS=-count=1 make test 通过：85 项 Python 检查、6 份事件契约样例、主模块及独立插件 Go 竞态测试全部通过；相关 HTTP/TLS socket 用例获得权限后完成，未因沙箱限制跳过 |
| 构建与 ABI | make build wasm 通过，Observer/Consumer/fixture 构建与 Wasm ABI/gRPC hostcall 检查通过 |
| HTTP/HTTPS 名称链路 | go test -count=1 -tags=integration -v ./tests/integration -run '^TestHTTPNamesThroughKafkaToDoris$' 通过，64.894 秒；两种协议均验证异步日志、三个名称的 Kafka/Doris/视图快照、重命名历史及包装字段不入库 |

本次定向入库回归复用上一节临时独立消费组，结束后已停止临时 Consumer；原消费组的恢复元数据和位点未修改。未重新执行上一节 451.185 秒的完整本地集成套件，也未部署生产；当前修复的全量单元/竞态、构建/ABI、阻塞故障及 HTTP/HTTPS 名称入库结果以上述记录为准。

## 2026-10-21：归属 API 数值字符串错误码修订

当前契约替代此前英文业务码：成功仍为 HTTP 200 / "000000" / success=true；无结果或多条结果均为 HTTP 200 / "650013" / success=false，统一映射 lookup_invalid_response，不能依据该码或消息推断 unknown_host/unknown_api_key。

第三方参数校验失败为 HTTP 200 / "100001" / success=false，映射 lookup_unavailable。认证失败改为 HTTP 401 / "401" / success=false；合法包装中的 Unauthorized 消息也进入既有脱敏、非阻塞日志队列。

旧英文码、数字类型业务码和 HTTP 200 / "401" 不作为有效兼容格式。

HTTP 401 始终按访问故障分类；只有满足 JSON 类型、严格字段、控制值及大小约束的认证响应才记录动态字段。错误正文畸形、类型不符、读取失败或超限时仅保留固定诊断，不回显正文。查询预算、256 条日志队列及丢失计数保持原行为。

Kafka/Doris 结构和事件枚举不变；失败侧 ID/名称/版本为 null，成功侧快照保留。

| 验证 | 本次结果与边界 |
| --- | --- |
| 无缓存全量检查 | GOFLAGS=-count=1 make test 通过：85 项 Python 测试、6 份事件样例、主模块与独立插件 Go 竞态全部通过；真实 HTTP/TLS 用例获得端口权限后执行 |
| 新码与兼容边界 | 服务/客户均覆盖 650013 与 100001 的 data 缺省/null、零条/多条消息不改变分类、矛盾 success/非空失败 data 拒绝、旧英文业务码及数字类型业务码拒绝；HTTP 400/429/5xx 保留原回归 |
| 认证响应与隔离 | HTTP 401 包装、Unauthorized 日志、凭据/token 脱敏、正文读取失败/畸形/超限/未知字段和矛盾控制值均验证；650013、100001、401 的双侧独立失败测试保留另一侧 ID/名称/版本；日志背压、token 清理及额度释放回归通过 |
| 构建与文档 | make build wasm 通过，Observer/Consumer/fixture 构建与 Wasm ABI 检查通过；归属接口文档 7 份 JSON 示例可解析，契约校验和 git diff --check 通过；组件说明及 Kafka 接入指南已同步当前映射 |
| 定向名称入库 | 使用既有临时消费组执行 HTTP/HTTPS 名称链路，整体 112.506 秒未通过；HTTP 子用例通过（39.81 秒），HTTPS 第二次请求等待 Doris 可见性失败（HTTPS 子用例 72.55 秒）。两个接口均已返回 mapped；测试日志显示连续 Doris SQL 读取超时，随后只读诊断测得宿主机负载 109.27、交换分区约 3589 MiB 已使用，不据此宣称 HTTPS 端到端入库验收通过 |

临时验证 Consumer 已由监督脚本停止，原组位点、恢复元数据及运行配置未更改。未重跑完整本地集成或部署生产，保留失败日志 /tmp/identity-error-codes-integration.log；环境恢复后仍需复验 HTTPS 端到端名称入库。


## 2026-10-22：归属查询结果缓存

Observer 的服务与客户查询分别增加实例内 LRU 成功缓存，默认每类 10000 条、TTL 30 分钟。只有出现瞬时故障时，才允许继续使用旧值，最长再用 15 分钟，同条目失败后 5 秒内不重查。

缓存命中和并发查询合并先于远端并发/速率额度检查，部分命中不被另一侧过载清除。服务键包含规范 Host、集群和环境；客户键使用进程随机密钥的 HMAC-SHA256，不保存原始 token 或响应消息。实例重启清空缓存，独立配置可关闭任一接口的缓存和查询合并。

内部错误区分允许回退的网络/超时/5xx/有效 429/本地额度不足，以及必须作废旧值的 401/403、100001/650013、非法响应或其他明确错误。迟到成功不写缓存；迟到明确错误可撤销旧条目，已冻结事件保持不变。

HTTP 日志仍仅由实际调用产生，沿用有界非阻塞队列；缓存命中、合并等待、旧值回退、失败、容量淘汰及条目数提供两类固定指标，不引入 Host 或摘要标签。Kafka/Doris 的字段、摘要与事件枚举保持既有契约。

| 验证 | 本次结果与边界 |
| --- | --- |
| 全量单元检查 | make test 通过：85 项 Python 检查、6 份事件契约样例、主模块与独立插件 Go 竞态测试全部通过，使用默认 Go 测试缓存；真实 HTTP/TLS 端口用例获得权限后执行。最后补充未约定 HTTP 600 不允许回退的边界，两个归属相关包的竞态回归再次通过 |
| 缓存与资源边界 | 可控时钟覆盖 TTL、刷新后续期、宽限期硬截止、5 秒重查间隔、关闭缓存与零宽限期、失败不缓存、LRU 淘汰、部署上下文和进程隔离；20 个并发加入者只共享一次服务/客户查询，立即清理自身 token；额度占满时命中/单侧成功/旧值仍保留，等待者截止不取消共享任务，迟到 worker 不提前释放额度或更新快照 |
| 错误策略与日志回归 | HTTP 503、有效 429 允许回退；401/403、100001/650013、非法响应清除旧值，后续 503 无法恢复被清除条目。原有阻塞日志 writer、300 次双侧查询、token 清理与额度释放回归通过；迟到明确错误清除旧值也有竞态测试 |
| 构建与 ABI | make build、make wasm 通过；Observer/Consumer/fixture 构建与 Wasm ABI/gRPC hostcall 检查通过，无 socket imports |
| 完整本地集成 | GOFLAGS=-count=1 make local-test 通过，156.536 秒；业务 JSON/SSE/unknown、Host 筛选、正文边界、Kafka 黑洞、确认丢失、消费攒批/再均衡/恢复、冲突、归属快照与 Wasm 下载故障恢复全部通过 |
| HTTP/HTTPS 缓存入库 | TestCachedHTTPNamesThroughKafkaToDoris 的 HTTP、HTTPS 均通过；每种协议 5 次观察请求各调用服务/客户接口 3 次（首次、成功刷新、失败刷新），验证新鲜命中、刷新与旧值回退。三个名称在两类事件、Kafka 原消息、Doris 独立列/event_json 及视图中一致，历史旧名称保留；关闭缓存的原名称用例也通过 |
| 配置与文档 | 本地/生产示例、Compose、Kubernetes 与离线打包配置测试通过；归属实现说明、组件说明、Kafka 指南及 Doris 字典/生成器同步缓存语义。9 份 JSON 文档示例均可解析，git diff --check 通过 |

本地原 Consumer 的 readyz 返回 503，本次未修复或重置其消费组。完整集成使用临时独立组 identity-cache-validation-20261022（临时健康端口 19994，flush_interval_ms=1000）写入既有 metering_development，结束后监督脚本已停止临时 Consumer，保留原组位点、恢复元数据及运行配置。

只重载本地 Observer 与 Envoy 以使用新构建；联调继续保留现有 Kafka/Doris 数据卷。诊断日志为 /tmp/identity-cache-local-test.log、/tmp/identity-cache-validation-consumer.log 及 /tmp/llm-cache-make-test.log。

Wasm SHA-256 为 62b26402c0f6eff9efb6b95625cbb0e1350657f09d690d465b70d2c1b55dcc3e。

本次采用合成第三方目录，不代表真实第三方数据、生产容量或 G0–G5 已验收。缓存会使名称与归属变更在正常情况下最多延迟约 30 分钟，持续瞬时故障时最多约 45 分钟反映到新请求；历史请求保持既有冻结快照。

## 2026-10-23：认证响应头即时撤销缓存

两个归属接口收到 HTTP 401/403 响应头后，立即向协调器确认不可回退的 lookup_unavailable，撤销旧缓存以及同键尚未冻结的候选。401 正文仍在原查询任务与原截止时间内读取，仅用于既有脱敏日志；正文阻塞、读取失败或随后取消不能将已确认的认证失败改为可沿用旧值的超时。403 保持固定诊断。

通知不提前释放查询额度或清理仍在使用的客户 token，不新增正文读取任务。

撤销同时覆盖新鲜命中、重查冷却期、共享查询等待者，以及条目已被 LRU 淘汰或过期后仍被请求持有的候选。待冻结候选通过有界生命周期的共享状态接收撤销；已冻结事件保持不变，另一侧成功结果保留，后续新请求仍可重新查询，不增加失败负缓存。同一实际查询的失败指标仅计一次。

| 验证 | 本次结果与边界 |
| --- | --- |
| 无缓存全量检查 | GOFLAGS='-count=1 -p=1' make test 通过：85 项 Python 检查、6 份事件契约样例、主模块及独立插件 Go 竞态测试全部通过；串行运行测试包，真实 HTTP/TLS 用例完整执行 |
| 响应头与正文边界 | net.Pipe 覆盖服务/客户接口的完整 401、正文超时、读取失败和 403；确认认证失败先于正文处理发布，分类不因取消改变，合法完整消息仍脱敏记录，残缺正文仅记录固定诊断 |
| 撤销与资源回归 | 覆盖新鲜/冷却/淘汰/过期候选、并发共享等待者、失败指标只计一次、待冻结状态清理及后续重新查询；真实 HTTP 慢速 401 验证两侧独立撤销、无旧值回退、不提前释放额度或清理 token，后续 503 不能恢复旧归属 |
| 构建与 ABI | make build wasm 通过；Observer、Consumer、fixture 构建及 Wasm ABI/gRPC hostcall 检查通过，无 socket imports |
| HTTP/HTTPS 专项入库 | go test -count=1 -tags=integration -timeout=180s -v ./tests/integration -run '^TestCachedHTTPNamesThroughKafkaToDoris$' 通过，共 18.424 秒；每种协议 6 次观察请求各实际调用服务/客户接口 4 次，覆盖缓存命中、刷新、503 旧值回退、冷却和慢速 401 |
| 认证失败事件 | 最后一次请求的客户状态为 lookup_unavailable，客户 ID、名称、API key ID 和映射版本在两类事件中均为 null，身份无效且不进入 usage_effective；服务侧仍保留允许回退的名称。逐字核对 Kafka 消息与 Doris event_json，同时验证独立列和请求视图 |
| 完整本地集成 | GOFLAGS='-count=1 -p=1' make local-test 未通过，600.199 秒触发测试总超时；此前出现业务网关 403、Doris SQL i/o timeout 及事件可见性超时。超时栈在等待 SQL 入库，不是目录夹具清理阻塞；上述专项通过不能代替完整联调验收 |
| 文档与清理 | 归属实现说明、组件说明和 Kafka 指南已同步响应头撤销与诊断正文边界；gofmt 与 git diff --check 通过。两次临时 Consumer 均已停止，原组位点、恢复元数据及仓库运行配置未修改 |

联调复用临时独立组 identity-cache-validation-20261022、健康端口 19994 和当前开发库 metering_development。

原 Consumer 的 readyz 仍为 503，本次未修复该问题或重置其位点；本地 Observer 已重载新构建，保留现有 Kafka/Doris 数据卷。全量检查日志为 /tmp/identity-auth-header-make-test-serial.log，构建日志为 /tmp/identity-auth-header-build.log，完整联调失败日志为 /tmp/identity-auth-header-local-test.log，专项成功日志为 /tmp/identity-auth-header-focused-test.log。

本次使用合成第三方目录，未验收真实第三方或生产 G0–G5。


## 2026-10-26：运行时网关名称与独立分发包

- Wasm 启动时读取 `node.metadata.NAMESPACE`、`node.metadata.NAME`，写入 `gateway_instance_id=namespace/pod-name`；不修改已有网关 Pod 模板，JSON 配置已移除静态实例 ID。名称复用时标识也复用；缺失、非法或超过 128 字节时停止采集并计数，业务放行。
- 打包不再查询 Kubernetes 或保存 Pod 名称/UID；按命名空间和工作负载标签生成一份共享 EnvoyFilter。默认选择器为 `istio=ingressgateway`，可重复指定 `--gateway-label` 替换。Release 同步改用可选 `RELEASE_GATEWAY_LABELS`。
- `make test` 通过：87 个 Python 用例、主模块及插件 Go 竞态测试。`make wasm` 及 ABI 检查通过。新包 `dist/package-runtime-name` 的 SHA256SUMS、全部 k8s YAML 和根 EnvoyFilter 的 kubectl 客户端校验通过。
- Kubernetes 1.22.17 / Istio 1.13.5 隔离用例通过，命名空间 `metering-wasm-runtime-name`，run-id `b79567b9962a`。先验证单副本 JSON/SSE/unknown 及 Consumer 停止恢复，再将网关从 1 扩到 2；扩容期间 EnvoyFilter 的 resourceVersion 和 spec 均未改变。两个副本分别记录自己的 `namespace/pod-name`，三种请求各执行一次，累计 18 条事件进入独立 Doris 数据库，独立消费组位点追平。原有 istio-system 网关的 Pod 名称、UID、重启次数均不变。
- 证据：`.tmp/k8s-collection/kind-kind/metering-wasm-runtime-name/b79567b9962a/result.json`、`gateway-scale.result.json`、每个 Pod 的请求结果及配置转储。测试与分发包的 Wasm SHA256 相同：`9472342fda72187321d314389edf945bf7a80aba85b412c9061de3215db8b323`。
- 原有 Compose `GOFLAGS=-count=1 make local-test` 未通过：事件等待失败并在 600 秒超时，现场 Consumer 报 `watermark_untrusted` / 分区暂停。未清库、重置或跳过其 offset；这项失败与上述独立 topic/数据库的 Kubernetes 用例分别记录。隔离用例通过不代表生产 G0–G5 验收。
- 升级须移除旧包按 UID 命名的 EnvoyFilter，避免与共享过滤器同时安装；配置与 Wasm 配套更新，历史事件的 Pod UID 保留原值。


## 2026-10-26：EnvoyFilter 命名空间及多工作负载隔离修复

- P1：恢复 `match.proxy.metadata.NAMESPACE`，仅移除 Pod `NAME` 限制。根配置命名空间的渲染产物同样保留目标代理命名空间约束。
- P2：资源名称由排序后的工作负载标签生成 `gateway-observer-<16位摘要>`；不同标签独立，同一标签在参数顺序、启用/关闭和 Wasm 版本变化时名称不变。分发 manifest 记录 `gateway_filter_name`，回退命令按原清单删除资源。迁移需先移除旧的固定名或按 UID 命名的过滤器，选择器变更也需处理旧资源。
- `make test` 通过：88 个 Python 用例及主模块/插件 Go 竞态检查。`make wasm`、ABI 检查、`GOFLAGS='-count=1 -run=TestWasmDownloadArtifact' make local-test` 通过；本次未重跑已知失败的 Compose 全套集成测试。
- `make k8s-test K8S_TEST_ARGS='--namespace metering-wasm-scope-review'` 通过，run-id `8202f2f8839b`。真实 Istio 控制面分别验证错误选择器、错误代理 NAMESPACE 不加载插件且业务健康请求返回 200，恢复后插件重新加载。
- 在同一测试命名空间应用第二套工作负载过滤器，名称分别为 `gateway-observer-c55628380056da13`、`gateway-observer-ce7dcee9e7e22ca6`；原资源的 resourceVersion 和 spec 不变。随后完成 JSON/SSE/unknown、Consumer 停止/恢复、网关 1→2 扩容，18 条事件进入独立 Doris 库且位点追平，既有 istio-system 网关身份及重启次数不变。
- 证据目录：`.tmp/k8s-collection/kind-kind/metering-wasm-scope-review/8202f2f8839b/`，包含 `workload-isolation.result.json`、`gateway-scale.result.json` 与 `result.json`。真实根配置命名空间的跨命名空间场景本次未另建网关验证；根命名空间产物的 NAMESPACE 约束由渲染回归测试与客户端校验覆盖。
- 新包 `dist/package-runtime-name-isolated` 的全部文件摘要、k8s 资源与两种状态 EnvoyFilter 的 kubectl 客户端校验通过。默认过滤器名称为 `gateway-observer-3c6cdab7dccf3f46`，Wasm 摘要与真实联调一致。


## 2026-10-26：Pod DNS subdomain 名称边界修复

- 分开验证命名空间与 Pod 名称：命名空间保持 DNS label 的 63 字节限制，Pod 名称按 Kubernetes DNS subdomain 的整体 253 字节规则，不再对每段误加 63 字节限制；实例标识 `namespace/pod-name` 仍不得超过 128 字节，不截断名称。
- 先补回归并复现旧实现：命名空间 test 配合 64 字符 Pod 名称，以及两类合法 128 字节实例标识，均未产生有效 Start。最小修复后通过，另覆盖 129 字节拒绝、64 字符命名空间拒绝、非法点/连字符边界和非 ASCII 拒绝。
- `make test` 通过（88 项 Python 测试、主模块和插件 Go 竞态测试）；TinyGo 及 ABI 检查通过；本地 Observer/Envoy 加载新产物后，`GOFLAGS='-count=1 -run=TestWasmDownloadArtifact' make local-test` 通过。未重跑已知失败的 Compose 全套用例。
- 独立 Kubernetes 用例 `make k8s-test K8S_TEST_ARGS='--namespace metering-wasm-pod-name'` 通过，run-id `a5407427a99d`，继续覆盖部署隔离、1→2 网关扩容及 18 条事件入库。
- 随后运行 `.tmp/verify_long_pod_name.py`，在同一隔离命名空间创建真实 Pod（名称为 64 个 a），经同一 EnvoyFilter 自动安装插件。JSON/SSE/unknown 三类请求分别保存完整实例名称（87 字节），新增 6 条事件进入独立 Doris 库，累计 24 条提交完成；原有 istio-system 网关未变。该长名 Pod 已删除。
- 证据：`.tmp/k8s-collection/kind-kind/metering-wasm-pod-name/a5407427a99d/long-pod-name.result.json`、`requests.long-pod-name.json`、`result.json`。新包 `dist/package-pod-name-fix` 的 Wasm 摘要与真实长名 Pod 验证一致：`3795ee822b8a13c5a12763cf7d79b34871b82931a7c3c72622de7514942c71e6`。

## 2026-10-29：保留 usage 改写，缩短暂停并加强失败恢复

- 保留 `stream=true` 时自动添加或覆盖 `stream_options.include_usage=true`。从请求头开始计时，默认/最大改写截止时间 450 ms，tick 默认/最大 10 ms；旧合法配置的 2000 ms/100 ms 在运行时收紧。500 ms 为暂停目标，调度或恢复 hostcall 暂时失败时允许短暂超出。
- 改写恢复使用独立优先队列；正文回调和 JSON 解析结束均检查截止时间，超时不提交改写。超时恢复先调用 Resume，再清理旁路，不复制缓冲前缀；恢复失败保留状态并重试，下次正文回调直接透传。SDK 指标新增非 panic 调用，指标故障不打断恢复。
- `GOFLAGS='-count=1 -p=1' make test` 通过：90 项 Python 测试及主模块/插件 Go 竞态测试。新增用例覆盖读取/替换失败、恢复/上下文切换暂时失败、下一正文回调自恢复、配置更新、上下文删除、观察超时堆积、指标失败、旧配置兼容及 Observer 失联后仍成功补充参数。最后补充用例后的插件竞态测试也通过。
- SDK 独立执行 `go test -race -count=1 ./proxywasm ./proxywasm/proxytest` 通过；`make build`、`make wasm` 与 ABI 检查通过。Wasm SHA-256：`c1c7027d9e8ee53131c478d3ed967f9650237cfcbfa19b77a6b946ed5ba47ae1`。
- `GOFLAGS='-count=1 -p=1 -run=^TestWasmRewriteFailOpen$' make local-test` 通过。测试使用隔离的 `istio/proxyv2:1.13.5`、合成上游及不可达 Observer，分别覆盖 HTTP/1.1 与 HTTP/2 的成功改写、非法 JSON、超限、trailers 和慢上传。trailers 测试显式启用 Envoy 两端 HTTP/1 trailers，避免将默认丢弃行为误判为插件行为。
- 慢上传故意不发送尾片，等待上游收到原始前缀后才继续上传；最后一次实测分别为 HTTP/1.1 466.9 ms、HTTP/2 455.3 ms，最终响应 200、上游正文与原文逐字节一致。测试使用 1200 ms 失败阈值以容忍调度抖动，同时记录实测延迟；这不是对 500 ms 硬上限的证明。
- 完整 Kafka/Doris 联调未完成：`make local-up` 在既有开发库关系清单校验处退出，错误为 `Existing Doris schema differs from the current model; initialize an isolated empty database`。未更改既有表或数据，测试启动的 Compose 服务已停止，数据卷保留。没有执行生产 G0–G5 或 VM trap/OOM 验收；插件定时器无法替代宿主/进程级故障保障。
