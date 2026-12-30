# AI 网关测试用例指南

先按变更选择测试。只改一个部署模式的清单，就验证该模式的产物和部署。改了代码，先跑 `make test`，再合并下表中受影响的用例。性能压测单独安排。所有命令从仓库根目录执行，每条 E2E 命令代表一次独立运行，结束后清理本轮资源。

## 按改动选择测试

| 改了什么 | 本次要验证什么 |
| --- | --- |
| 只改文档 | 检查链接、命令和用例名。无需构建镜像或启动集群。 |
| 只改 `DEPLOY_MODE=envoy make package` 生成的清单，无代码变化 | 只走[独立 Envoy](#独立-envoy-端到端测试)。核对实际 YAML，跑对应包的双池测试。涉及 EPP 时选 EPP 包。无需全量单测、Istio 或压测。 |
| 只改 Istio 部署清单 | 核对实际包，按链路选 [deployment](#istio-部署与扩容专项deployment)、[并发限流](#并发限流-e2e) 或双插件共存。涉及远程加载再选 [ECDS](#istio-ecds-故障专项ecds7-项)。 |
| 修改打包、渲染脚本或公共模板逻辑 | 跑基础测试，重新生成受影响的包。共享逻辑影响两种模式时分别检查产物并验证部署。归档变化还要检查解包后的文件、镜像列表和校验和。 |
| 网关 Wasm、SDK、加载或传输 | 做 ABI 检查。按插件选真实转发、配置错误、下载失败、运行异常及恢复用例。共享 SDK 另跑 [SDK 测试](#第三方-proxy-wasm-go-sdk-端到端测试16-项)。 |
| Observer、请求或响应解析 | 从 [Go 集成用例](#go-集成用例) 选 JSON、SSE、缺失 usage、慢上传、输入估算或请求头。长流和断连再跑[本地回归](#本地-docker-功能回归)。 |
| API key、用户身份或归属 | 按受影响的插件跑 [API key 专项](#api-key-请求头来源专项)。用户头扣费选 coexistence，名称缓存选 HTTPNames 和 CachedHTTPNames 对应用例。 |
| SQLite、投递模式、Kafka、Consumer 或 Doris 写入 | 按路径选择崩溃重放、模式切换、批量上限、再均衡、写入确认丢失、凭据与幂等测试。直写 PVC 恢复单独选 Doris 部署。 |
| 日月汇总、迁移或调度 | 跑 [Doris 汇总](#独立-doris-汇总集成测试)，按入口补 `TestUserDailyMonthlySummaries`、`TestDirectSpoolSummary`。 |
| 并发规则、租约、Counter Service 或 Redis | 跑[并发限流 E2E](#并发限流-e2e)。仅管理接口可选 management-only。涉及计数或 Lua 时加[真实 Redis](#真实-redis-管理接口组件验证)。 |
| Token 配额、重置、双插件顺序 | 跑[双插件共存](#双插件共存)和相关 Redis 用例。仅管理接口与重置可按[配额专项](#token-管理接口与重置专项)验证两条投递路径。 |
| 吞吐、内存、长时间稳定性或容量验收 | 功能验证后，单独跑[性能与压力测试](#性能与压力测试)，保留负载参数、基线和实测结果。 |

涉及故障放行时必须验证上游确实收到请求、响应和长流完整、依赖恢复后功能恢复。限流还要证明有效策略能拒绝请求。每轮记录所选用例、通过与失败、跳过、Pod 重启和清理结果。定向通过只覆盖所选范围。历史结果见[验证记录](verification/README.md)，生产 G0–G5 按[生产验收手册](production-acceptance.md)执行。

## 基础测试与用例发现

使用 Go 1.25.0、TinyGo 0.40.1 和 Python 3.10+。修改协议先执行 `make generate`。

| 命令 | 范围 |
| --- | --- |
| `make test` | 采集契约校验、`tests/` 下的 Python 单测、Go 主模块及三个 Wasm 模块的 `go test -race ./...`。带 integration 标签的测试另跑。 |
| `make test-rate-limiter` | 开发时快速复查 Counter Service、限流清单渲染和限流插件。代码改完仍跑完整基础测试。 |
| `make wasm` | 构建采集、限流、认证三个 Wasm 并检查 ABI。已执行 `make package` 或 `make k8s-test` 时可复用其检查。 |

单元用例随代码变化，可直接列出当前工作区的名称。Python 命令只发现用例，Go 命令会编译测试程序。

```bash
python3 - <<'PY'
import unittest
def show(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            show(item)
        else:
            print(item.id())
show(unittest.defaultTestLoader.discover("tests", pattern="test_*.py"))
PY
go test -list '^Test' ./...
(cd plugins/gateway-observer && go test -list '^Test' ./...)
(cd plugins/rate-limiter && go test -list '^Test' ./...)
python3 scripts/k8s_collection.py test --list-tests
```

## 独立 Envoy 部署后冒烟测试

在仓库根目录使用 Python 3.10+、Helm 3 和 kubectl。每次明确指定集群、命名空间和推理池 Release。脚本校验 Chart、资源归属和副本状态，不会自动选池。下例中的 ai 和 deepseek 请替换成实际值。

### 检查指定 Release

```sh
export CONTEXT=my-cluster NAMESPACE=ai RELEASE=deepseek
make smoke-test-standalone
make smoke-test-standalone GROUPS=basic,forward BASE_URL=https://deepseek.ai.example.com
```

`MODEL` 可省略或留空。两种情况下，普通请求和 SSE 请求都不发送 `model` 字段，由上游选择默认模型。如果上游要求指定模型名，请在命令中加上 `MODEL=deepseek-v4-flash-0731`。

默认 `MODE=existing`。需要读取 Helm release 记录、StatefulSet、Service、Pod、ConfigMap、EPP Deployment 及转发 Pod 端口的权限。默认分别直连各 Envoy Pod，使用 DNS 格式的 Host，真实推理会消耗用量并留下采集记录。可选 `BASE_URL` 追加一次外部入口检查，地址填写可信入口的根 URL，脚本会附加 `/v1/chat/completions` 并发送测试凭据。模型需支持 OpenAI Chat Completions 和 SSE，流式请求要求返回 usage 以校验用量。

通过已安全注入的环境变量提供专用 `SMOKE_API_KEY`、`SMOKE_USER_ID` 和可选的无效认证 Key `SMOKE_INVALID_KEY`。缺少 Key 时检查 401 和 `missing_api_key`。未知 Key 在内置模拟器上检查 403 和 `service_not_allowed`，外部认证服务检查 401 和 `invalid_api_key`。验证采集还需 Go 1.25 和只读 `SMOKE_DORIS_DSN`，使用从执行机可达、带库名的 MySQL DSN。脚本按独立的 x-sfe-request-id 查询 events_raw，校验同一 observation 的开始和结果事件、网关身份和模型上报的输入输出 Token。Doris 直写及 Kafka 经 Consumer 写入均检查最终可见结果。等待上限为配置的刷新间隔加 90 秒。

### 如何执行完整限流测试？

仅设置 `SMOKE_API_KEY` 时，脚本使用该 Key 查询规则和用量。`ReadOnly` 通过表示查询成功，即使没有配置规则也能通过。`[N/A] ...Reject 未开启临时规则` 表示本次没有主动触发拒绝，无法据此确认限流是否生效。

| 开关 | 默认值 | 启用后验证的行为 |
|---|---|---|
| `ENABLE_QUOTA_TEST` | `false` | 为专用 Key 临时设置独立并发和 Token 规则，验证槽位占用、释放、扣费及 Token 拒绝 |
| `ENABLE_SHARED_QUOTA_TEST` | `false` | 临时创建或修改共享并发规则，验证共享槽满额时的拒绝及释放后的恢复 |

**只在无业务或维护窗口同时开启两项测试。共享并发上限会暂时降至 1，该 Service 端口上的其他请求也可能收到 429。** 共享槽已有占用时脚本停止该项。管理 API 不支持按版本写入，测试期间请暂停其他程序对目标规则的修改。

以 `kind-kind` 集群的 `default/llm-pool` 为例，先通过环境变量注入专用 `SMOKE_API_KEY`，该 Key 应无人共用且没有已有独立并发或 Token 规则。以下命令只执行并发和 Token 两组，无需配置 Doris 连接。

```sh
: "${SMOKE_API_KEY:?请先设置专用测试 Key}"
export SMOKE_API_KEY SMOKE_USER_ID=smoke-test-user
make smoke-test-standalone \
  CONTEXT=kind-kind NAMESPACE=default RELEASE=llm-pool \
  MODEL=deepseek-v4-flash-0731 GROUPS=concurrency,token \
  ENABLE_QUOTA_TEST=true ENABLE_SHARED_QUOTA_TEST=true
```

如需同时检查转发、采集和其他适用功能，先设置只读 `SMOKE_DORIS_DSN`，再去掉 `GROUPS`。下面的示例适用于支持默认模型的上游。

```sh
make smoke-test-standalone \
  CONTEXT=kind-kind NAMESPACE=default RELEASE=llm-pool MODEL= \
  ENABLE_QUOTA_TEST=true ENABLE_SHARED_QUOTA_TEST=true
```

两个开关可以单独使用。只允许修改专用 Key 规则时，去掉 `ENABLE_SHARED_QUOTA_TEST=true`。

- 共享测试将上限暂设为 1，通过 SSE 占用共享槽，从另一副本验证并发 429 及其错误信息，等待释放后再次请求。单副本只验证本副本。模型响应过快，三次仍无法观察到重叠时报告失败。
- 专用 Key 测试验证独立槽占用和释放。无共享配置且未开启共享测试时跳过该项。双开时再验证独立槽用尽后借用共享槽，第三个请求被拒。
- Token 测试核对真实扣费，调整临时额度到零，验证 429、Token 拒绝信息和 Retry-After，删除临时规则后验证恢复。

### 恢复限流规则

脚本先写入本地恢复记录，结束或收到 SIGINT、SIGTERM 时先删除临时独立规则，再恢复原来的启用状态、时段、上限及说明。原来没有共享规则时删除临时规则。并发组和 Token 组各有 120 秒执行上限，超时后启动恢复。服务端更新时间由管理 API 重新生成。保留 `dist/smoke/<RUN_ID>/`，进程被强制终止或清理失败时，在原工作目录运行以下命令。

```sh
make smoke-test-standalone-restore CONTEXT=my-cluster NAMESPACE=ai \
  RELEASE=deepseek RUN_ID=替换成原运行目录名
```

恢复校验目标 Service UID 和当前规则。发现冲突时不覆盖他人的规则，请先核对当前配置和恢复记录。无未恢复项目时重复执行不会再次修改规则。

### 如何在已有池制造饱和并验证 EPP 排队？

**仅在维护窗口执行。** 先排空业务和待投递的采集记录，暂停其他发布及配置同步。测试会让整个 Release 的网关滚动更新两次，期间可能中断长连接、延迟其他请求或短时不可用。Observer 使用 emptyDir 时，重建 Pod 会丢弃尚未投递的数据。测试会产生真实推理用量。即使当前没有启用排队，也可以显式运行以下命令。

```sh
make smoke-test-standalone CONTEXT=kind-kind NAMESPACE=default RELEASE=llm-pool \
  GROUPS=queue ENABLE_QUEUE_TEST=true STRICT=true
```

- 按正常推理要求通过环境变量提供 `SMOKE_API_KEY`、`SMOKE_USER_ID` 和可选的 `MODEL`。已开启认证时，另需四个不同的测试 Key，通过 `SMOKE_QUEUE_KEY_L`、`SMOKE_QUEUE_KEY_M`、`SMOKE_QUEUE_KEY_A`、`SMOKE_QUEUE_KEY_B` 注入，认证服务应依次返回 low、middle、high、high。内置模拟器可依次使用 `key-low`、`key-middle`、`key-high`、`key-high-b`。未开启认证时，脚本通过调度头模拟四个身份。确保已有配额允许并发测试，排队开关不会修改限流规则。
- 需要创建和删除临时 ConfigMap、Service、Deployment，修改并观察 StatefulSet，读取 EPP 日志和转发 Pod 端口的权限。仅支持无分区的 RollingUpdate。原网关配置必须与仓库 Chart 使用该 Release Values 渲染的结果一致。
- 脚本新建临时 EPP，读取原成员列表和模型指标。切换网关配置后，直连第一个 Envoy Pod，分两轮各发一个流式请求（每个最多 1024 个输出 Token）。只调低临时 EPP 判定饱和的阈值，不修改模型指标。等待队列深度阈值为 1，KV Cache 阈值默认为 0.0001。若空闲时已有缓存，可设置 `SMOKE_QUEUE_KV_THRESHOLD`，取值大于 0 且不超过 1，使空闲时有效饱和度低于 1、负载期间达到或超过 1。
- 仅在使用 llm-d-inference-sim 且 Pod 标签为 `app=vllm-mock` 或 `app=sglang-mock` 的测试池中，可显式设置 `SMOKE_QUEUE_SIMULATOR=true`。临时 EPP 将运行请求数作为利用率输入，负载请求带 `ignore_eos=true`，以便未模拟 KV 的后端也能持续触发饱和。若未指定 `MODEL`，临时网关只给冒烟请求的 EPP 副本补入合成模型名，两个后端仍使用各自的默认模型。报告用 `queue_load_metric=running_requests` 标明此模式。这能验证排队行为，不能验证正式 KV 阈值或模型名路由。
- `Queue.PriorityFairnessAndOverflow` 依次让 L、M、A、A、B 填满五个位置，验证额外请求触发 `RejectedCapacity` 且仍能获得模型响应。关闭负载流后，按 EPP 请求 ID 检查高等级优先、同等级跨身份轮询和同身份先进先出。`Queue.Timeout` 通过临时 EPP 的低优先级请求总数及 `EvictedTTL` 计数增量确认唯一一次超时，并检查请求等待至少 10 秒后正常转发。两项均需模型支持持续 SSE 和及时释放资源。指标缺失、恒为零、生成过快或无法维持饱和时会失败，不会自动增加并发。
- `Cleanup.queue` 切回原配置并删除临时资源，随后复验转发。原 Helm Values、原 EPP 和模型成员不变。强制中断或清理失败时，保留 `dist/smoke/<RUN_ID>/queue.json`，使用上文恢复命令并指定原 RUN_ID。

### 已有池的故障注入

默认关闭。仅在维护窗口执行，先排空业务和待投递的采集记录，暂停其他发布和配置同步。**整个 Release 的网关 StatefulSet 会依次滚动更新四次**，长连接可能中断，采集可能丢失，限流可能暂时失效。Observer 使用 emptyDir 时，Pod 重建会丢弃尚未投递的本地数据。

```sh
make smoke-test-standalone CONTEXT=kind-kind NAMESPACE=default RELEASE=llm-pool \
  GROUPS=fault ENABLE_FAULT_TEST=true
```

按正常业务请求提供测试身份和可选的模型名。除读权限外，还需要创建和删除临时 ConfigMap、patch 和观察 StatefulSet、读取 Pod 日志的权限。脚本先逐副本检查基线，再通过临时配置分别让 Envoy 无法连接本 Pod 的 Observer、Counter Service，最后让采集和限流 Wasm 指向不存在的文件。每轮检查普通请求、SSE 及连接失败计数或加载错误，最后切回原始配置并核对依赖调用。不会停止共享 Redis、Doris，也不修改 Helm Values。仅支持无分区的 RollingUpdate。

异常退出后检查报告中的 `Cleanup.fault`。进程被强制终止或清理失败时，用上文的 `make smoke-test-standalone-restore` 命令和原 RUN_ID 恢复。命令核对 Service、StatefulSet 身份和当前挂载，再恢复原 ConfigMap 并清理本次临时配置。

### 完整隔离验证

```sh
make smoke-test-standalone MODE=full CONTEXT=my-cluster NAMESPACE=ai RELEASE=deepseek
make smoke-test-standalone MODE=full CONTEXT=my-cluster NAMESPACE=ai RELEASE=deepseek GROUPS=routing,queue
```

使用参考 Release 的实际组件镜像和入口端口，在同一集群的新命名空间内用仓库 Chart 安装公共资源、两个双副本测试池、模拟模型和认证服务。参考池未运行 EPP 时读取 Helm Values 的 EPP 镜像。使用独立 Redis、Doris 和测试直写配置，禁用外部 Istio 入口。该模式验证所选镜像与仓库 Chart 的组合。不会升级参考 Release 或复制其连接凭据。

需要创建和删除 Namespace、安装 Helm Chart、管理测试资源、读取日志、exec 和端口转发权限。节点须能拉取项目镜像、EPP、python:3.10-slim、redis:8.6.1 和 apache/doris:all-in-one-4.1.3。私有镜像需预加载或提供节点级拉取能力。保证单机 Doris 所需的内存和磁盘容量。若日志出现 inotify 实例不足，请检查节点资源和其他并行测试负载。完成后仅清理本次创建的命名空间。

| GROUPS | 测试内容 |
|---|---|
| basic | 组件、监听和成员可用性 |
| forward | 普通和 SSE 请求，隔离池额外检查上游错误 |
| collection | 用量事件、唯一观察、Token 准确性 |
| auth | 认证放行和拒绝，隔离池额外检查超时放行 |
| concurrency | 共享和独立并发、借用、跨副本拒绝和恢复 |
| token | 实际扣费、额度拒绝和恢复，隔离池额外检查身份、跨池隔离和双限流 |
| routing | 已有池按可用证据验证当前策略。隔离池逐一切换 least_request、round_robin、running_requests、waiting_requests、kv_cache、context_length 和 weighted，用 SSE 跨越策略切换，交换指标及调整权重验证命中变化，核对网关和 EPP 的 Pod UID 与容器重启次数保持不变 |
| queue | 已有池显式开启或隔离池默认运行，以 EPP 出队记录验证优先级、公平轮询、FIFO，检查队满及超时回退 |
| discovery | 成员可用性。隔离池额外覆盖热更新、HTTP/TCP 健康检查和 SSE 排空 |
| fault | 已有池显式开启后验证 Wasm、Observer 和 Counter Service 故障。隔离池额外覆盖 Redis、Doris 和 EPP |

#### 已有池如何验证实际选址？

已有池需要 2 至 8 个可区分的成员。脚本向同一个 Envoy 副本发送请求，并从该副本管理端口的 `/clusters?format=json` 读取 `models` 的上游地址及计数。只有一个地址的 `rq_total` 增加 1 时才能归属该次请求。所有已有池策略均无需模型返回 `x-model`。EPP 策略还会检查每次探测时 `cluster.epp-pick.upstream_rq_204` 恰好增加 1，并通过 Pod IP 映射实际命中的实例，每个成员需要对应同命名空间中的一个 Pod 和一个推理端口。

```sh
make smoke-test-standalone GROUPS=routing STRICT=true MODEL=demo-pool
```

- EPP 的聊天请求需要指定池内所有实例都接受的 `MODEL`。混合后端请在 Pod 模板上设置 `llm-d.ai/engine-type=vllm` 或 `llm-d.ai/engine-type=sglang`，并确保发现规则使用的标签也在模板上。使用 llm-d-inference-sim 时，可在两个后端分别追加 `--served-model-name vllm-mock demo-pool` 和 `--served-model-name sglang-mock demo-pool`，保留原名并提供共同别名。
- 验证负载时，脚本通过 Pod 端口转发读取 `/metrics`。运行请求数取 `vllm:num_requests_running` 或 `sglang:num_running_reqs`，等待请求数取 `vllm:num_requests_waiting` 或 `sglang:num_queue_reqs`，KV 使用率取 `vllm:kv_cache_usage_perc` 或 `sglang:token_usage`。SGLang 按优先级拆分运行数或等待数时只读取汇总值。
- `running_requests` 全部空闲时，脚本会通过网关启动一条最多生成 1024 个 Token 的 SSE，用 `rq_active` 确认持续占用。每次探测前等待 2 秒供 EPP 刷新，依次发送 4 个普通请求，要求全部命中空闲成员。测试结束即关闭负载流。仅在支持 `ignore_eos` 的模拟器上设置 `SMOKE_ROUTING_SIMULATOR=true` 以延长负载流。
- 加权策略要求上下文范围可比较，且各项有效指标共同指向唯一最优成员。成员变化、流提前结束、指标缺失、负载排名变化或背景流量导致无法归属时报告 SKIP。已确认命中繁忙成员或未观察到选址接口成功响应时报告 FAIL。报告中的 `routing` 记录命中顺序、预期成员以及负载采样结果。

已有池默认不制造饱和，未配置排队时显示 N/A，已配置时显示 SKIP。显式设置 `ENABLE_QUEUE_TEST=true` 后两种池均会临时启用测试配置。用 `MODE=full GROUPS=queue` 在隔离池通过模拟指标制造饱和，验证队列行为，同时确认开关排队时仅替换 EPP。

### 如何查看执行过程和结果？

两种模式默认在终端实时打印用例、步骤、观测值和判定结果，同步写入 `dist/smoke/<RUN_ID>/execution.log`。用例连续约 5 秒没有新输出时会提示已用时间。另开终端可用 `tail -f dist/smoke/<RUN_ID>/execution.log` 跟踪进度。日志不记录请求或响应正文、凭据、用户标识和 Doris 连接串。

下面节选了已有池中 `running_requests` 的一次成功探测，实例名和数值为示例。

```text
[RUN] Routing.running_requests
  [3] 所有实例空闲，构造 1 个 SSE 长请求，stream_tokens=1024
  SSE 实际命中 model-a
  [4] 发送 4 个探测请求，预期候选 model-b
  第 1/4 次探测，等待 2s 供 EPP 采集指标
  请求前，读取各实例 /metrics
    model-a  running_requests=1
    model-b  running_requests=0
  Envoy rq_total 增量 model-a=0，model-b=1
  实际选择 model-b
  EPP 204 增量 1，预期 1
  请求后，读取各实例 /metrics
    model-a  running_requests=1
    model-b  running_requests=0
  命中符合预期，负载排名稳定
```

每轮都核对请求前后的模型指标。汇总只统计探测请求的命中分布，单独列出 SSE 负载请求数。若已有唯一最优实例，则直接探测。隔离池的“模拟注入”表示写入测试模型的指标值，实际命中由测试模型返回的实例名确认。

同目录的 `report.md` 和 `report.json` 汇总 PASS、FAIL、SKIP、N/A。失败及清理错误返回非零退出码。已有池可设置 `STRICT=true` 将 SKIP 视为失败，full 始终严格检查。

## 独立 Envoy 端到端测试

只改独立清单时，按下面三步执行。若直接编辑了生成文件，先保留改动，跳过重新打包，以免覆盖待测内容。

可先执行 `python3 -m unittest discover -s tests -p test_standalone_envoy.py` 检查池配置、打包选项、镜像归档和 EPP 约束。

验证 Helm 拆分时，准备下述独立发行包与本次源码构建的 Observer 镜像，在仓库根目录执行 `python3 -u scripts/k8s_standalone.py --package dist/package --helm-observer llm-token-stats-observer:<实际版本>`。脚本使用 kind-kind，在临时命名空间安装一个公共 release 和两个推理池，EPP 常驻，默认原生策略不调用 EPP。检查转发、跨副本扣费、并发与摘除、Token 限流、Doris 入库、单池 Observer 滚动、Redis 停机后及 Redis 与 Doris 同时停机时的转发、卸载单池后的共享资源和另一池。预期 7 个 PASS，结束后删除临时命名空间，诊断保留在 dist/e2e 下。

1. 从模板生成包时执行 `DEPLOY_MODE=envoy make package`，默认目录为 `dist/package`。自定义目录时打包和测试使用相同的 `PACKAGE_DIR`。
2. 对照[独立部署手册](standalone-deployment.md)检查该目录的 `manifest.json`、`00_nstruction/`、`01_application/` 和受影响的可选清单。核对镜像、端口、选择器、配置挂载和池名。脚本读取包内镜像列表和 Redis 清单，重新渲染两个池并缩短 Observer 刷新间隔。若改动只在成品 YAML 中生效，需在隔离环境按部署手册应用该文件，检查工作负载就绪和相应业务行为。
3. 执行 `make k8s-test-standalone PACKAGE_DIR=dist/package`。本机 Docker 需有 Redis、Doris 和 python:3.10-slim。脚本向 kind-kind（Kubernetes 1.22.17）加载镜像，在关闭注入的 metering-wasm-envoy-* 命名空间共用测试 Doris 和 Redis，无需 Istio 或推理 CRD。

| 预期通过的用例 | 核对内容 |
| --- | --- |
| `TestStandaloneForward` | 模型响应和上游错误原样透传 |
| `TestStandaloneMixedUpstreams` | 不同端口的指定 Pod 和域名同池转发，域名由集群内测试 Service 模拟 |
| `TestStandalonePerEndpointProbes` | 同池 HTTP 独立端口与 TCP 探针，热改端口、禁用和重新启用 |
| `TestStandaloneHealthRecovery` | HTTP 探针失败后摘除，恢复后继续转发 |
| `TestStandaloneEDSHotUpdate` | 按名和外部 IP 切换、错误配置与误删保护、空池、SSE 排空、网关不重启 |
| `TestStandalonePoolCharge` | 首次扣减 5 个 Token，同池另一副本拒绝，另一池放行 |
| `TestStandaloneQuotaAndDrain` | 跨副本并发拒绝、跨池隔离、标签摘除时 SSE 完成、空池恢复 |
| `TestStandaloneTokenQuota` | Token 额度拒绝 |
| `TestStandaloneDoris` | 用量入库 |
| `TestStandaloneWasmMissing`、`TestStandaloneWasmInvalid` | 两个 Wasm 缺失或损坏时仍转发 |
| `TestStandaloneRedisFailure` | Redis 停机时放行 |

每项都要有 `--- PASS`。脚本退出时自动删除本次命名空间，诊断保存在 `dist/e2e/<命名空间>/`。若中断后有残留，按实际名称执行 `kubectl --context kind-kind delete namespaces <命名空间>`。

### EPP 选址与回退

用 `make package DEPLOY_MODE=envoy PACKAGE_DIR=dist/package-epp PACKAGE_ARGS=--enable-epp` 打包，然后运行 `make k8s-test-standalone PACKAGE_DIR=dist/package-epp`。测试脚本读取包内镜像列表，两个池各启动一个 EPP，复用上述十二个用例。另在 A 池加入一个上报 20 个运行请求的模型，两个网关分别发送短、长输入，验证上下文过滤，再将两实例的范围调整为相同，验证实际命中低负载模型。伪造的目标、优先级和实例固定请求头不得影响选址。比较模型接收的正文摘要，运行中关闭 EPP，验证已有流结束、EDS 回退和 EPP 重建后恢复。诊断目录包含 EPP 日志。

EPP 包还要逐项核对 `TestEPPContextAcrossGateways`、`TestEPPReadiness`、`TestEPPRunningRequests`、`TestEPPInvalidPayload`、`TestEPPFallback`、`TestEPPRecovery`、`TestEPPSingleObservation`，覆盖跨网关选址、就绪、负载、异常正文、回退、恢复和单次采集。

## Kubernetes 端到端测试

入口为 `make k8s-test`。环境固定为 Kubernetes 1.22.17、Istio 1.13.5 控制面和 `istio/proxyv2:1.13.5` 数据面。无筛选参数时运行采集全量，双插件共存需单独选择。测试使用合成流量。

### 环境与拓扑

需要 Go 1.25.0、TinyGo 0.40.1、Python 3.10+、Docker、kind、kubectl、istioctl，以及已安装 Istio gateway 注入模板的 kind 集群。默认 context 为 `kind-kind`，集群名为 `kind`，隔离命名空间为 `metering-wasm-verify`。

```text
隔离 Kubernetes 命名空间
  Istio 测试网关（1→2 副本）→ fixture
             │ 远程 Wasm 下载 / gRPC 旁路
             ↓
       Observer × 2 → Kafka → Consumer → Doris

  集成测试 Job → 独立 Envoy Pod → 合成上游
             └→ e2e 网关 / Observer / Consumer / fixture
                         └→ 同一命名空间内 Kafka / Doris
```

Kafka、Doris 也在本次命名空间内启动，不连接宿主机端口，不依赖 Compose、`KAFKA_EXTERNAL_HOST` 或旧联调数据。测试数据随命名空间删除；无持久卷、hostPath、hostNetwork 或 Docker socket 挂载。Kafka 明文、Doris root 空密码仅用于隔离合成测试。

原 Istio 网关部署验收保留 STRICT mTLS、真实 XDS、EnvoyFilter 选择器和网关扩容检查。Go 故障回归使用关闭 sidecar 注入的独立 Envoy Pod，以便精确注入下载、暂停恢复及连接故障；这些 Pod 使用相同版本的真实 Envoy，其故障断言不等同于 Istio 控制面故障验收。

### 执行

```sh
# 只列出名称，不构建或连接集群
python3 scripts/k8s_collection.py test --list-tests
# 选择一个或多个 Go 顶层用例，运行其全部子用例
make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestCollectionEndToEnd --test TestRequestInputTokensThroughGatewayToDoris'
# 专项组可独立执行，也可与 --test 组合
make k8s-test K8S_TEST_ARGS='--context kind-kind --group deployment'
make k8s-test K8S_TEST_ARGS='--context kind-kind --group ecds'
# 单独验证 Doris 直写和 PVC 恢复
make k8s-test K8S_TEST_ARGS='--context kind-kind --group deployment --observer-output-mode doris'
# 采集全量，含直写吞吐测试
make k8s-test K8S_TEST_ARGS='--context kind-kind'
```

`make k8s-test` 编译服务、Wasm 和 Go 测试二进制，并进行 Wasm ABI 及 SDK 缓冲区所有权检查；它不依赖 `make test`。脚本构建 Observer、Consumer、fixture 镜像，选中 Go 用例时额外准备 integration 镜像，将需要的镜像及 Kafka、Doris、Istio proxyv2 导入 kind，再启动环境。镜像版本取当前 HEAD 的 Git tag，无 tag 时取至少 12 位 commit 短 hash；相同提交的本地修改会重新构建并导入。

筛选参数均通过 `K8S_TEST_ARGS` 传入：

| 参数 | 覆盖范围 |
| --- | --- |
| `--test TestXxx` | 精确匹配一个 Go 顶层用例，可重复指定；执行其全部子用例，不支持正则或子用例路径 |
| `--group integration` | 全部 Go 集成用例 |
| `--group deployment` | Istio 部署、选择器与工作负载隔离、正常 JSON / SSE / unknown 采集、非白名单请求、Consumer 恢复及网关扩容 |
| `--group ecds` | 7 类 ECDS 故障、透传、原地恢复及关闭态验收 |
| `--group coexistence` | 双插件共存，检查两个网关副本的过滤器顺序、本地 429 采集、依赖停机和恢复；验证 `user_id_header` 自定义候选顺序、空白及超长回退、未配置头不回退、跨网关按所选用户扣费与 400/429，以及非法用户头配置故障放行及恢复。单独运行，可追加 `--rate-limiter-upgrade-image` 验证旧镜像及 Redis PVC 原地升级 |

采集专项和 Go 用例可组合，取并集并去重。未知名称在连接集群前报错。并发限流独立测试使用 `make k8s-test-rate-limiter`，见[并发限流用例清单](#并发限流-e2e)。只选 Go 用例时不创建外层 Istio 测试业务栈，也不执行部署、扩容或 ECDS 专项。ECDS 单组仅准备必要的 Istio 测试栈，使用一个网关副本；只有部署专项执行扩容。所有执行都保留基础设施检查和既有网关前后对照。涉及加载、传输或 fail-open 的改动必须选择对应故障场景，汇总逻辑改动另运行需要 Doris 的 `make summary-test`。

列举用例时直接调用上述 Python 命令；通过 `make k8s-test` 传入 `--list-tests` 仍会先执行 Makefile 的构建依赖。

`--proxy-version` 同时约束隔离 Istio 网关、集成网关和 Go 测试创建的所有临时 Envoy。测试器只在本轮测试的隔离 EnvoyFilter 中覆盖版本匹配，使 1.13.5 实际运行 ECDS；生产模板的版本限制保持原值。结果记录指定镜像，并检查实际 Pod 镜像、加载指标、SSE 透传及事件入库，避免把插件未加载时的业务 200 判为验收通过。

命名空间必须以 `metering-wasm-` 开头。重复执行只清理带有本测试归属标签的同名环境；没有归属标签时拒绝删除。原 `istio-system` 网关不参与发布，测试前后核对其 Pod UID、名称和重启次数。

Job 的 ServiceAccount 只有本命名空间内 Pod、ConfigMap 的创建、读取、列举、删除及 Pod 日志读取权限。临时 Envoy 配置由 ConfigMap 提供；请求正文透传测试通过 initContainer 将本次 Wasm 复制到 emptyDir，下载故障测试使用远程 Wasm。Job 不编译代码、不调用 Docker，不带宿主机 kubeconfig。

### 测试组织

Go 测试保留在 `tests/integration/`，由 Job 执行，禁止直接在宿主机运行。部分 Consumer / Observer 故障在 Job 进程内启动真实 Go 组件，与真实 Kafka、Doris 交互，便于控制 rebalance、黑洞和确认丢失；这些测试与独立 Deployment 的部署验收互补。

Istio 部署验收使用独立的 `llm-metering-k8s-<run-id>` topic / 消费组和 `metering_k8s_<run-id>` 库；迁移场景使用同一隔离命名空间内的 `llm-metering-development` 和 `metering_development`，额外 topic / 消费组按场景随机生成。

### 结果与检查

结果在 `.tmp/k8s-collection/<context>/<namespace>/<run-id>/`，保留所选场景的版本、镜像、实际清单、config_dump、请求、Doris 回执、消费位点、网关扩容结果和 `integration.log`。`result.json` 在成功和失败时均记录 `scope`（`full` / `selected`）、`selected_groups`、`selected_tests`，并用 `groups` 记录各组状态；未选择的组为 `not_selected`。所选场景及公共检查全部通过才写整体 `status=passed`，定向通过不代表全量通过。

Go Job 的 `integration.test_names` 和 `passed_tests` 记录实际通过的顶层用例。日志必须与所选顶层用例集合一致，任何缺失、额外执行、子用例跳过或失败均使验收失败。Job 不自动重试，失败返回非零并保留诊断。

**历史结果（2026-11-02）**  在 `kind-kind` / `metering-wasm-verify` 完成全量验证：部署验收及 18 项顶层 Go 集成测试全部通过，含子测试共 61 个通过条目，无跳过；Kafka、Doris 均为零重启，原网关未变化。HTTP/1、HTTP/2 正文超时分别在约 461 ms、454 ms 恢复原始前缀转发。结果目录为 `.tmp/k8s-collection/kind-kind/metering-wasm-verify/d98fef6deb49/`。

该测试 Doris 的容器限额为 3 GiB，使用 FE 512 MiB / BE 256 MiB JVM 堆、BE 50% 进程内存上限，并将可用内存低水位上限设为 256 MiB，避免默认水位阻塞小容器的 Stream Load。该预算仅服务于本组本地合成测试。

```sh
kubectl --context kind-kind -n metering-wasm-verify get deployment,pod,job,svc
kubectl --context kind-kind -n metering-wasm-verify logs job/llm-token-stats-collection-integration
kubectl --context kind-kind -n metering-wasm-verify port-forward service/llm-token-stats-wasm-gateway 28080:8080
```

在另一终端发送合成请求：

```sh
curl --noproxy '*' -N -H 'Host: wasm-verify.local' -H 'Authorization: Bearer synthetic-test-key' -H 'Content-Type: application/json' \
  --data '{"model":"fixture","stream":true,"messages":[{"role":"user","content":"synthetic Kubernetes verification"}]}' \
  http://127.0.0.1:28080/v1/chat/completions
```

### 清理

测试结束后用本轮的 context 和命名空间清理测试资源。使用下方清理入口时会先校验归属，也可以在确认归属后直接执行 `kubectl --context <本次测试的上下文> delete namespaces <本次创建的命名空间>`。

```sh
make k8s-clean K8S_TEST_ARGS='--context kind-kind'
# 等价命令：
python3 scripts/cleanup_k8s_collection.py --context kind-kind

# 自定义命名空间示例
make k8s-clean K8S_TEST_ARGS='--context kind-kind --namespace metering-wasm-example'
```

清理只传相同的集群、命名空间参数，不传 `--test`、`--group` 或 `--list-tests`。清理校验命名空间前缀、归属标签和本地状态，删除整个测试命名空间，包括 Kafka、Doris、Job、临时 Envoy 和全部测试数据。其他命名空间、既有 Compose 环境及本地诊断文件保留。脚本创建的端口转发在成功、失败或中断时关闭，手工 port-forward 由调用终端停止。

VM / Envoy 自身崩溃、节点故障、生产第三方归属服务、生产容量和长期稳定性不在本组本地合成测试的验收范围内。

修复版本评估仅更新隔离测试网关及临时 Envoy，不修改原控制面或业务网关。旧 1.13.x 已复现 ECDS 宿主崩溃，不能以本次结果宣称其更新安全；生产版本组合需另行验收。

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
| `TestWasmConfigurationDiagnosticsAndFailOpen` | 分别以 `json` 和 `struct` 注入 `multiple_fields`、`field_type`、`api_key_headers` 三类坏配置，检查字段级诊断、正文原样转发及配置和请求敏感内容的保密。 | [tests/integration/logging_test.go](../tests/integration/logging_test.go#L84) |
| `TestWasmHostAllowlist` | 验证 Host 大小写、尾点、端口和多级子域的匹配，以及根域、相似域、IP、非法 Host 的跳过采集行为。伪造转发头不影响匹配，业务正文保持原样。 | [tests/integration/identity_lookup_test.go](../tests/integration/identity_lookup_test.go#L127) |
| `TestAPIKeyHeadersThroughGateway` | 真实 Envoy → 合成 gRPC 接收端核对 Start 中的原始密钥及配额摘要；覆盖有序候选、Bearer、重复头、非法值、字段缺失、null 和空数组，逐请求确认业务 200。 | [tests/integration/api_key_headers_test.go](../tests/integration/api_key_headers_test.go) |
| `TestBearerPrivacyAndInvalidInputs` | 验证合法、重复、逗号拼接、缺失和非 Bearer 凭据的归属与业务转发，核对开始与响应事件中的密钥摘要或 null，确保 Doris 事件、Kafka 消息及组件日志均未泄漏原始凭据。 | [tests/integration/identity_lookup_test.go](../tests/integration/identity_lookup_test.go#L21) |
| `TestClientRequestIDsRemainSeparateObservations` | 核对客户端请求 ID 的优先级、回退规则与持久化。同一客户端 ID 的重试仍各自生成独立的 `observation_id`。子用例为 `priority`、`retry_fallback`、`empty_fallback`、`invalid_fallback`、`long_fallback`、`duplicate_fallback`、`missing`、`invalid`。 | [tests/integration/request_ids_test.go](../tests/integration/request_ids_test.go#L18) |
| `TestRequestHeadersThroughGatewayToDoris` | 验证用户 ID 请求头的优先级、变更和关闭，以及额外头、重复头和原始 `Content-Length` 的快照，核对事件 JSON、Doris 列和查询视图。 | [tests/integration/request_headers_test.go](../tests/integration/request_headers_test.go#L24) |
| `TestStreamUsageInjection` | 在真实代理中核对单片、分片、超时、显式关闭与超限请求的上游正文摘要及 SSE 用量。 | [测试源码](../tests/integration/request_tokens_test.go) |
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

## 双插件共存

两种投递模式均检查 Observer 实时扣减。Kafka 模式下 Consumer 无需 Redis 凭据。运行 `go test -race ./internal/observation ./internal/quotaingest ./internal/consumer ./internal/producer` 检查单次提交、失败指标及历史消息兼容性。

双插件测试在 IPv4 单栈 kind 环境对 Counter Service 使用 `V4_ONLY`，避免上游 DNS 返回的无效 AAAA 地址。测试网关使用 `ndots:4`，优先按完整名称解析 `service.namespace.svc.cluster.local`。若缺身份请求持续返回 200，先核对 Envoy 管理接口 `clusters` 中 `rate-limiter-counter-service` 的实际地址与 Service ClusterIP，再检查远程 Wasm 下载和配额决策。

共存脚本在热应用前为配置和 HTTP 过滤器分配同一个新 ECDS 订阅名，避免恢复旧订阅。排查热更新时，应同时核对订阅名、Pod 重启次数和上一实例的日志。详见[双插件对照记录](verification/stream-usage-injection.md#订阅与策略隔离后的完整回归)。

过滤器顺序、共享身份、跨副本扣费或任一插件停用行为变化时，单独执行 `coexistence`。默认走 Kafka，直写模式追加 `--observer-output-mode doris`。不能与其他组或 `--test` 混用。

```bash
make k8s-test K8S_TEST_ARGS='--context kind-kind --group coexistence'
```

| 场景 | [脚本](../scripts/k8s_coexistence.py)中的检查 |
| --- | --- |
| 安装、停用和恢复 | 分别先装限流和采集，确认两个副本过滤器顺序、429 采集及单插件行为。升级时追加 `--rate-limiter-upgrade-image <旧镜像>`，先检查旧策略，再核对升级和 Redis PVC。 |
| 流式用量注入 | 在两个副本分别验证缺失时补入 `include_usage` 和保留显式 `false`。 |
| 身份和配额 | 跨网关共享额度、用户头候选和回退、缺失用户 400、超额 429、非法配置放行和恢复、管理重置。 |
| 依赖故障 | Counter Service 或 Redis 停机时验证真实转发，恢复后重新拒绝超额请求。Observer 停机时分别验证允许和拒绝，恢复后核对采集。 |
| 域名 | 两个插件的 Host 列表独立生效。 |

### Token 管理接口与重置专项

`coexistence --quota-management-only` 冷启动两插件，运行配额定向用例。专项测试在空 Redis 中直接写入规则，无需预置账本标记；完整 `coexistence` 中也保留 `token_quota_management_reset`。定向用例覆盖新完整写入格式、GET query 身份、无 ETag/版本、指定用户清零后重新入账及 429、全用户清零、DELETE 后重建从零开始。保留原有用户头候选、双副本共享额度、上游命中及 Doris 统计事件检查。分别执行：

```bash
make k8s-test K8S_TEST_ARGS='--context kind-kind --namespace metering-wasm-quota-api-doris --group coexistence --observer-output-mode doris --quota-management-only'
make k8s-test K8S_TEST_ARGS='--context kind-kind --namespace metering-wasm-quota-api-kafka --group coexistence --observer-output-mode kafka --quota-management-only'
```

单元测试另外验证重置后迟到请求继续扣、已入账事件重放不恢复累计、大整数与溢出、最新规则立即切换、删除重建以及禁用保留累计。此项通过不表示规格中的全部故障及容量矩阵已完成。每轮结束删除本次创建的命名空间并保留本地诊断。

### 真实 Redis 管理接口组件验证

[真实 Redis 用例](../internal/counterservice/handler/quota_realredis_test.go)使用 `integration` 构建标签，只连接独立的 loopback Redis；未提供地址时直接失败，不静默跳过。它启动真实 HTTP 管理处理器并执行 Redis Lua，覆盖并发独立/共享槽查询、禁用后的占用、token 跨端口共享、单用户及全用户重置、迟到扣减、去重、删除重建、整数边界和账本不可用响应。

```bash
docker run --rm -d --name llm-token-stats-quota-api-redis \
  -p 127.0.0.1:16379:6379 redis:8.6.1 --save '' --appendonly no
TOKEN_QUOTA_TEST_REDIS_ADDR=127.0.0.1:16379 GOMAXPROCS=1 \
  go test -tags=integration -count=1 -v \
  -run '^TestQuotaManagementRealRedis$' ./internal/counterservice/handler
docker rm -f llm-token-stats-quota-api-redis
```

此项是组件验证，不包含真实 Envoy 转发、Doris/Kafka 投递及生产容量验收。每次使用唯一测试键前缀，结束时仅清理该前缀。

## 并发限流 E2E

在仓库根目录执行以下命令。测试使用 `kind-kind`、Istio 1.13.5、Docker、TinyGo 0.40.1 和 `nghttp`。

```bash
make k8s-test-rate-limiter
make k8s-test-rate-limiter RATE_LIMITER_E2E_ARGS='--loading-only'
make k8s-test-rate-limiter RATE_LIMITER_E2E_ARGS='--management-only'
```

Make 目标会构建测试镜像和故障 Wasm 并导入测试镜像。通过 `RATE_LIMITER_E2E_ARGS` 传入 `--namespace` 和 `--output` 可指定隔离命名空间和诊断目录。套件默认在结束时删除本次创建的命名空间，保留 `results.json`、`report.md`、网关配置和日志。双插件共存使用 `make k8s-test K8S_TEST_ARGS='--context kind-kind --group coexistence'`。

以下用例名称与报告一致，执行逻辑见[限流 E2E 脚本](../scripts/k8s_rate_limiter.py)。

#### 执行模式与用例数量

| 模式 | 未提供 `--fault-wasm` | 提供 `--fault-wasm` |
| --- | ---: | ---: |
| `--headers-only`，[请求头专项](#api-key-请求头来源专项)与环境检查 | 5 | 5 |
| 默认，限流专项 | 71 | 74 |
| `--loading-only`，仅执行加载故障和环境检查 | 11 | 14 |
| `--management-only`，管理 API 与环境检查 | 10 | 10 |

用例数按完整执行至清理计算，含原有资源配置检查。`--management-only` 先通过真实网关 429 确认插件激活，再执行 CRUD、占用查询、导入、分页、校验、无目标放行、共享前置、写删竞态和整数边界九项；不代表完整短 TTL、长流和加载故障套件通过。环境异常时，报告可能提前结束并写入异常记录。

套件复用本地 Istio，在隔离命名空间运行两个测试网关副本、Counter Service、Redis 和模拟 HTTP/SSE 上游。启动和加载故障恢复阶段均通过真实租约占满额度，确认两个副本返回 HTTP 429，以验证限流已生效。

#### Counter Service 配置与租约（13 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `CS-服务配置CRUD` | 使用新 /conn-quota 按命名空间、Service、端口和 api_key_hash 创建、查询、更新和删除规则。查询含 Key 的 SHA256 摘要，省略明文和 `domain`，更新后返回新的 `periods`，删除后查询返回 404。 |
| `CS-槽位占用查询` | 使用 120 秒租约，POST /conn-quota/usage 分别查询独立池和共享池；禁用仍显示占用，过期残留不计入，缺规则容量为 null，旧管理路径返回 404。 |
| `CS-服务规则导入脚本` | 输入先列独立规则、后列共享规则的 JSON。导入成功且查询到正确额度，非法更新失败退出并保留原配置，两次执行均无明文 Key 输出。 |
| `CS-分页列表` | 空结果返回 `configs: []`。写入 15 条规则后用 `limit=2` 按游标翻页，收齐全部 Service 和端口，响应省略明文 Key 和 `domain`。 |
| `CS-新契约输入校验` | 裸服务名、FQDN、通配服务名、非法端口、`enabled: null`、旧 `domain` 字段或查询参数，以及试图覆盖上游身份的 `acquire` 请求均返回 400。 |
| `CS-规则优先级与独立额度池` | 已知 Key 先取得独立槽，再借用共享槽。共享槽占满时，空 Key 和未知 Key 被拒绝，禁用独立规则和释放原独立租约均不改变共享池占用。无规则或全部禁用时直接放行，重复释放返回 `released: false`。 |
| `CS-TTL续约释放` | 续约后，租约在原 TTL 过去后仍占槽。释放后的租约无法续约，过期租约可由下一次申请回收。 |
| `CS-无法识别目标放行` | `PassthroughCluster`、`BlackHoleCluster`、外部域名和其他集群域的目标均返回 HTTP 200 和 `{"allowed": true}`，无租约。 |
| `CS-分时规则校验与共享前置` | 缺少共享配置时写入独立规则返回 HTTP 400 和约定错误。禁用的共享配置满足前置条件。全天零额度查询返回 `periods`，跨午夜的相邻窗口可写入。12 种非法更新均返回 400 并保留原配置。存在独立规则时删除共享配置返回 409。 |
| `CS-共享删除与独立写入竞态` | 在真实 Redis 上执行 20 轮并发写删。独立规则写入成功时，共享规则删除返回 409，两条规则都存在。共享规则删除成功时，独立规则写入返回 400，两条规则都不存在。 |
| `CS-并发申请独立与共享槽` | 同时发出 40 次申请，包含两个已配置独立额度的 Key 和空 Key。恰好获得 7 个不同租约，两个独立池各占 1 个槽，共享池占 5 个槽，其余申请收到策略拒绝。 |
| `CS-最大整数额度往返` | 写入 64 位有符号整数最大值，配置查询和经过 Redis Lua 的申请响应均完整返回该值。 |
| `CS-重复续约与释放竞态` | 使用更短 TTL 重复续约后，真实 Redis 中的租约仍保留延长后的期限。执行 10 轮并发续约与释放，确认 Redis 租约指针和槽位均已清除，后续续约返回 `lease_not_found`。 |

#### 网关路由与并发策略（14 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `GW-真实路由目标与短名FQDN` | 分别通过 Service 短名和 FQDN 路由访问业务。两次请求均成功，调用记录中的 `upstream_cluster` 符合实际路由，Counter Service 均创建租约。 |
| `GW-跨域名共享及长请求续约` | 副本 0 上的 SSE 占槽超过初始 TTL，观察到至少两次续约且租约仍有效。副本 1 上访问同一服务端口的另一域名返回 429，流结束后恢复到 200。 |
| `GW-服务端口默认额度` | 无认证头的 SSE 占用共享槽后，错误格式的认证头和未知 Key 返回 429，配置了独立槽的 Key 仍可成功访问。 |
| `GW-独立槽满后借用共享槽` | 预先占满独立槽，SSE 借用同一端口的共享槽且只占一个槽。两池均满时，相同 Key 和空 Key 均返回 429，共享槽释放后恢复。 |
| `GW-东八区跨午夜分时边界` | 在测试 Counter Service 中设置策略时钟，从网关验证共享窗口 `22:00–02:00` 的起点、午夜前后、独立窗口起点、共享上限归零的终点及窗口外行为。采集请求状态和真实 `acquire` 响应。 |
| `GW-时段降额后原槽续约` | 两个 SSE 分别占用独立槽和共享槽。共享上限从 2 降为 0 后，新同 Key 和空 Key 请求返回 429。两个旧租约在切换后各完成至少四次续约，仍指向原池，响应都传输至 `[DONE]`，随后释放槽位。 |
| `GW-启动孤立规则告警与补齐恢复` | 向测试 Redis 写入三条异常规则，重启 Counter Service，检查日志包含服务、端口、Key 哈希和各自原因。缺少共享配置的独立规则先放行且不创建租约。补齐共享配置后，新请求立即占独立槽，下一请求返回 429。 |
| `GW-单连接HTTP2并发流` | `nghttp` 在同一连接上发出四个 HTTP/2 流。轮询 Redis 观察到两个独立槽和一个共享槽在用。帧记录显示三个 200 和一个 429，流结束后两个池均清空。 |
| `GW-服务命名空间端口隔离` | 主服务规则占满后，其他 Service、其他命名空间的同名 Service、同一 Service 的其他端口仍可申请租约。Service port 8081 转到 targetPort 8080 时按 8081 计数。 |
| `GW-subset及加权路由` | 分别采样 subset 和跨 Service 加权路由，调用记录覆盖各实际选中的目标且均创建租约。占满公共服务池后，对两个 subset 的加权路由请求均返回 429。 |
| `GW-服务规则热更新` | 在已有 SSE 持续占槽时将上限从 1 提升至 2，另一副本的新请求由 429 变为 200，原流正常结束。删除独立规则后请求放行。 |
| `GW-损坏规则fail-open` | 逐一删除或写坏 Redis 中的 `enabled`、`periods`，共 10 种场景。Counter Service 返回 500 和 `invalid_config`，业务返回 200，独立池和共享池均无租约。 |
| `GW-无上游路由目标放行` | 访问没有匹配路由的 Host，保留网关 404，调用记录中没有 `acquire`。 |
| `GW-上游错误原样透传` | `acquire` 明确允许后，模拟上游返回 429、500 或 503。网关原样返回相应状态码和业务错误体。 |

#### Host 前置过滤（6 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `FILTER-省略列表跳过限流` | 服务额度已满时，两个副本仍向上游转发请求并返回 200，未产生 acquire 调用。 |
| `FILTER-空列表跳过限流` | 服务额度已满时，两个副本仍向上游转发请求并返回 200，未产生 acquire 调用。 |
| `FILTER-匹配Host进入服务限流` | 精确 Host、带大写和端口的 Host、单级和多级通配子域均命中。两个副本共返回 8 次 429，并记录 8 次携带真实 `upstream_cluster` 的 `acquire` 调用。 |
| `FILTER-未命中零限流调用` | 占满额度后，从两个副本访问有路由的未匹配 Host、通配根域和相似后缀域名，6 次请求均到达上游并返回 200，`acquire`、`renew`、`release` 调用均为零。 |
| `FILTER-匹配域名共享额度` | 精确 Host 上的 SSE 占满额度，另一副本上命中通配规则的 Host 返回 429。原流正常结束，释放后请求恢复到 200。 |
| `FILTER-非法配置故障放行` | 应用非法匹配项 `*.`，确认即使额度已满，两个副本仍返回 200，且未发送 `acquire`。 |

#### Counter Service 调用故障与 Redis 停机（23 项）

##### 申请租约 `/acquire`（13 项）

每种故障独立注入，预期请求到达模拟业务上游并返回 HTTP 200，限流池无新增租约。

| 用例名称 | 故障场景 |
| --- | --- |
| `FAULT-acquire-503` | 返回 HTTP 503。 |
| `FAULT-acquire-500` | 返回 HTTP 500。 |
| `FAULT-acquire-invalid` | 返回 HTTP 200 和非法 JSON。 |
| `FAULT-acquire-timeout` | 响应延迟 2 秒，超过插件的 800 ms 调用超时。 |
| `FAULT-acquire-empty` | 返回 HTTP 200 和空响应体。 |
| `FAULT-acquire-null` | 返回 HTTP 200 和 JSON `null`。 |
| `FAULT-acquire-missing_allowed` | 返回 HTTP 200 和缺少 `allowed` 的空对象。 |
| `FAULT-acquire-unknown_denial` | 返回 HTTP 200、`allowed: false` 和未知原因 `unknown`。 |
| `FAULT-acquire-internal_error` | 返回 HTTP 200、`allowed: false` 和 `internal_error`。 |
| `FAULT-acquire-invalid_config` | 返回 HTTP 200、`allowed: false` 和 `invalid_config`。 |
| `FAULT-acquire-api_key_disabled` | 返回 HTTP 200、`allowed: false` 和旧原因 `api_key_disabled`。 |
| `FAULT-acquire-config_not_found` | 返回 HTTP 200、`allowed: false` 和旧原因 `config_not_found`。 |
| `FAULT-acquire-oversize` | 返回 HTTP 200 和超过 64 KiB 的响应体。 |

##### 释放与续约（6 项）

释放故障用例要求业务返回 200，租约指针到期后，下一次申请可清理旧槽位并取得租约。续约故障用例还要求原 SSE 正常传输至 `[DONE]`，并验证旧租约指针已过期。

| 用例名称 | 故障场景 |
| --- | --- |
| `FAULT-release-503` | `/release` 返回 HTTP 503。 |
| `FAULT-release-invalid` | `/release` 返回 HTTP 200 和非法 JSON。 |
| `FAULT-release-timeout` | `/release` 响应延迟 2 秒，触发调用超时。 |
| `FAULT-renew-503` | `/renew` 持续返回 HTTP 503。 |
| `FAULT-renew-invalid` | `/renew` 持续返回 HTTP 200 和非法 JSON。 |
| `FAULT-renew-missing` | `/renew` 持续返回 HTTP 200、`renewed: false` 和 `lease_not_found`。 |

##### Redis 停机与恢复（4 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `FAULT-Redis停机CounterService响应` | 等待隔离 Redis Pod 完全退出后直调 `/acquire`，耗时低于 800 ms，返回 HTTP 503、`allowed: false` 和 `redis_unavailable`。 |
| `FAULT-Redis停机网关放行` | 通过网关发起请求。调用记录确认 `/acquire` 返回 503 和 `redis_unavailable`，业务请求到达上游并返回 200。 |
| `FAULT-Redis不可用时冷启动下载服务` | Redis 停机期间重启 Counter Service，下载 Wasm 返回 200，内容与本地制品逐字节一致，网关仍返回业务 200。 |
| `FAULT-故障恢复` | 重启 Redis 并重建规则后，网关业务请求返回 200，等待限流池清空。 |

#### Wasm 加载、初始化与运行故障（10 项，另有 3 项需要故障 Wasm）

配置切换用例请求两个网关副本，预期业务请求均到达上游并返回 HTTP 200，切换期间的流量采样无连接异常或非 200 响应。带故障 Wasm 的三项额外检查日志标记，确认执行到了对应的初始化或回调路径。

| 用例名称 | 故障场景 | 执行条件 |
| --- | --- | --- |
| `FAULT-load-missing_cluster` | Wasm 下载指向不存在的 Envoy Cluster。 | 默认或 loading-only |
| `FAULT-load-connection_refused` | Wasm 下载连接被拒绝。 | 默认或 loading-only |
| `FAULT-load-dns_failure` | Wasm 下载目标域名无法解析。 | 默认或 loading-only |
| `FAULT-load-bad_sha` | 配置的 SHA256 摘要与下载内容不符。 | 默认或 loading-only |
| `FAULT-load-http_404` | Wasm 下载路径返回 HTTP 404。 | 默认或 loading-only |
| `FAULT-load-http_timeout` | 下载响应延迟 2 秒，超过 100 ms 下载超时。 | 默认或 loading-only |
| `FAULT-load-invalid_module` | 下载内容通过摘要校验，但并非有效 Wasm 模块。 | 默认或 loading-only |
| `FAULT-load-invalid_config` | 插件收到无法解析的业务配置。 | 默认或 loading-only |
| `FAULT-load-missing_runtime` | 插件指定的 Wasm runtime 不存在。 | 默认或 loading-only |
| `FAULT-load-fail_config` | 故障 Wasm 的插件初始化回调返回失败。 | `--fault-wasm` |
| `FAULT-load-trap_request` | 故障 Wasm 在请求头回调触发 trap。 | `--fault-wasm` |
| `FAULT-load-trap_response` | 故障 Wasm 在响应体回调触发 trap。 | `--fault-wasm` |
| `FAULT-load-冷启动无下载源` | 保持 Wasm 下载 Cluster 不存在并重启网关。新网关就绪后，两个副本均能透传业务。 | 默认或 loading-only |

#### 环境检查与异常记录

| 报告名称 | 场景和预期断言 |
| --- | --- |
| `ENV-原有资源配置保持` | 收尾时对比测试前后的 Deployment、EnvoyFilter 和 ConfigMap 快照，检查原有资源的配置与副本数一致。计入所有模式的常规用例数。 |
| `ENV-执行异常` | 准备、执行或收集证据过程中抛出异常时写入的失败记录。 |
| `ENV-清理异常` | 收尾阶段抛出异常时写入的失败记录。 |

## API key 请求头来源专项

采集侧在 Kubernetes Job 内使用固定 `istio/proxyv2:1.13.5`，观察接收端为合成 gRPC 服务，直接核对实际 Wasm Start 帧；该项不证明持久化成功。原有 Bearer 隐私用例另核对 Kafka、Doris 和组件日志。

```bash
make k8s-test K8S_TEST_ARGS='--context kind-kind --namespace metering-wasm-api-key-headers --test TestAPIKeyHeadersThroughGateway --test TestBearerPrivacyAndInvalidInputs --test TestWasmConfigurationDiagnosticsAndFailOpen'
kubectl --context kind-kind delete namespaces metering-wasm-api-key-headers
```

限流侧可仅运行头配置专项，使用真实 Istio 双副本网关、Counter Service 及 Redis：

```bash
make k8s-test-rate-limiter RATE_LIMITER_E2E_ARGS='--headers-only --namespace llm-token-stats-api-key-e2e --output dist/e2e/api-key-headers'
kubectl --context kind-kind delete namespaces llm-token-stats-api-key-e2e llm-token-stats-api-key-e2e-peer
```

专项覆盖 `GW-APIKey有序候选`、`GW-APIKey空配置`、`GW-APIKeyAuthorization`、`GW-APIKey策略与故障放行`：候选顺序、大小写、Bearer 前缀、重复/超长/空白/逗号回退、缺失/null/空数组、策略 429、依赖 503 下真实业务 200，以及非法配置禁用功能。脚本默认清理本次主命名空间和 peer 命名空间，保留输出目录中的报告及网关诊断；显式删除命令用于核实或补充清理。以上均为本地隔离验证，不代表生产 G0–G5 验收。

## 独立 Doris 汇总集成测试

执行 `make summary-test` 前确保本地测试 Doris 在 `127.0.0.1:19030` 可用，测试使用 root 创建并删除随机临时库。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `TestDorisNestedSummaries` | 通过 `make summary-test` 在临时 Doris 库运行。验证迁移可重复应用、日/月嵌套物化视图、T+1 调度、北京时间跨天跨月、保留边界、冲突回撤、零行替换和任务确认丢失后的恢复。 | [internal/summaryworker/worker_integration_test.go](../internal/summaryworker/worker_integration_test.go#L68) |

## 第三方 Proxy-Wasm Go SDK 端到端测试（16 项）

修改 SDK 时运行 `make -C third_party/proxy-wasm-go-sdk test`，示例改动另跑同目录的 `test.examples`。E2E 入口为 `make -C third_party/proxy-wasm-go-sdk test.e2e`。每个用例用对应上游示例配置启动真实 Envoy，启动与就绪探测见 [third_party/proxy-wasm-go-sdk/e2e/main_test.go](../third_party/proxy-wasm-go-sdk/e2e/main_test.go#L49)。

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

## 本地 Docker 功能回归

测试入口只创建带唯一运行 ID 的本地 Docker 容器，使用固定 proxyv2:1.13.5 镜像、实际 Observer Producer 和 Kafka。模型为合成 SSE 服务，不调用生产模型；输入正文可用独立工具离线核验 token 数。Kafka 收完事件并停止网关、负载和 Observer 后，再启动实际 Consumer/Doris 对账，以减少本地同时运行的内存需求。结束时只删除本轮容器，原始请求结果、配置、日志和报告保存在 `.tmp/collection-capacity/<运行ID>/`。

```sh
# 100 请求/并发 2，16K 合成输入/1K 合成输出
# 另含超过 32 MiB 的请求、65 秒流和服务端省略 usage
make collection-regression

# 长流过程中重启 Observer：业务继续完整，后续观察恢复并精确入库
make collection-fault-test
```

负载生成、合成模型和对账共用 [tests/capacity/main.go](../tests/capacity/main.go)。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `collection-regression / baseline` | 通过 `make collection-regression` 运行。无插件基线发送 100 个 16K 合成输入请求，检查业务响应并记录 RSS。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L491) |
| `collection-regression / enabled` | 启用插件，以同样的 100 个请求做对照，核查完整 SSE、Kafka 消费、Doris 用量和 RSS 增量。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L494) |
| `collection-regression / large-body` | 发送 4 个超过 32 MiB 的请求，验证正文能完整上传、业务成功且采集对账正确。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L498) |
| `collection-regression / long-stream` | 发送 2 个持续 65 秒的 SSE 请求，核对业务终态与采集用量。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L499) |
| `collection-regression / missing-usage` | 上游对 10 个请求省略 usage，核对完整业务响应和 Doris 中的 NULL、unknown 与缺失原因。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L500) |
| `collection-fault-test / observer-outage` | 通过 `make collection-fault-test` 发送 10 个 5 秒 SSE 请求，首批 2 个请求进行中重启 Observer。检查 10 个业务响应完整，后续 8 个请求精确对账。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L470) |

## 性能与压力测试

按目标单独执行，避免与其他压测或集群回归争抢资源。平时按 `--test` 选择功能用例。`TestPerformanceThroughGateway` 和 `TestPerformanceViewsAndReplay` 校验 TTFT、TPOT 数据是否正确，可随功能回归执行。无筛选的采集全量和 `--group integration` 都会运行 `TestDirectSpoolThroughput`，需要隔离负载时请避开这两个入口。

### Go 基准与直写吞吐

```bash
# 仅测 ACK 解码和上游集群名解析
go test -run '^$' -bench '^(BenchmarkBatchACKDecode|BenchmarkParseUpstreamCluster)$' -benchmem ./pkg/observationwire ./internal/counterservice/models
# 单独测 SQLite 积压及 Doris 恢复追平，按 Kubernetes 章节清理
make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestDirectSpoolThroughput'
```

### 单网关容量与混合上下文

以下命令按需任选。与本地功能回归共用 Docker 环境和报告目录。

```sh
# 不安装插件与启用插件两组，使用相同输入、连接协议和 Worker 数
# 开环单网关 200 QPS；20% 1M、50% 200K、20% 500K、10% 100K；60 秒 SSE
# 每组预热 60 秒、稳定 300 秒，随后排空
make capacity-test

# Worker 数是本地测试参数；网关副本数与单个网关的 Worker 数分别配置
make capacity-test CAPACITY_ARGS='--workers 4'

# 独立指定客户端连接数；两组使用相同设置
make capacity-test CAPACITY_ARGS='--workers 8 --connections 64'

# 独立功能验证：100 个混合上下文请求、并发 100、60 秒流及精确入库
# 不作为 200 QPS 容量通过
make capacity-test CAPACITY_ARGS='--mode context --workers 8 --connections 64'
```

工具默认本地 Worker 为 2，客户端连接数默认取 Worker 数的 4 倍且至少为 4；生产 Worker 数以目标网关实际配置为准。容量对照保持请求体采集关闭，插件透传请求正文。合成 1M 内容使用 1000000 次 ` word`，约 5 MB 加 JSON 字段；本测试使用的混合分布为 20% 1M、50% 200K、20% 500K、10% 100K。平均输入 410K token、正文约 2.05 MB，200 QPS 的正文入站速率约 410 MB/s（3.28 Gbit/s），每组 72000 请求约 147.6 GB。压测机、网关和 fixture 均实际传输正文，没有省略或压缩输入以降低负载。32 MiB 用例为大于 32 MiB 的真实序列化请求。

| 名称 | 描述 | 测试代码文件 |
| --- | --- | --- |
| `capacity-test / baseline` | 通过 `make capacity-test` 运行无插件基线。默认单网关开环 200 QPS、60 秒 SSE，预热 60 秒、稳定 300 秒，采样业务吞吐和 RSS。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L491) |
| `capacity-test / enabled` | 启用插件后重跑同一负载，核对输入比例（20% 1M、50% 200K、20% 500K、10% 100K token）、实际接收速率和采集完整性，并检查相对基线的 RSS 增量是否在 2048 MiB 预算内。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L494) |
| `capacity-test / mixed-context` | 通过 `make capacity-test CAPACITY_ARGS='--mode context'` 运行 100 个混合上下文请求，并发 100、60 秒 SSE，逐条校验入库结果。 | [scripts/collection_capacity.py](../scripts/collection_capacity.py#L455) |

### 合成输入校验

输入内容可通过以下独立工具验证。该依赖仅用于测试，不引入网关或 Observer：

```sh
python3 -m venv .tmp/capacity-tokenizer
.tmp/capacity-tokenizer/bin/pip install -r tests/capacity/requirements.txt
.tmp/capacity-tokenizer/bin/python tests/capacity/verify_token_profiles.py \
  --output .tmp/capacity-tokenizer/tokens.json
```

工具以固定版本 tiktoken 的 `cl100k_base` 检查四档内容恰有对应 token 数，保存 UTF-8 长度和摘要。此证据只覆盖输入内容，不包含真实模型的聊天模板、输出分词或推理性能。fixture 的 usage 仍由合成服务报告，不能将入库用量正确解释为真实模型完成了 1M 推理。

### 报告与通过条件

`environment.json` 保存镜像、Wasm 和负载二进制摘要、CPU/内存及全部参数。每个场景的 `load.json`、`requests.jsonl` 保存请求数量、并发峰值、调度延迟、状态、完整 SSE、客户端 usage 和端到端耗时。负载汇总每秒原子更新检查点；等全部已发请求退出后才写出 `finished=true`，此字段不代表业务成功。强制结束时保留 `finished=false`，该检查点中的请求数不作为最终精确总数。没有最终汇总也会保存失败报告并继续执行另一组，不再丢失整轮证据。`fixture.json` 另外保存服务端实际接受速率、上传数量、已上传字节及活跃流峰值，不能用客户端调度速率代替模型实际接收速率。

两组共同设置下游及上游 HTTP/2 每流窗口 64 KiB、连接窗口 16 MiB，允许最多 100000 流；这些是本地对照参数，未修改生产网关。fixture 增量丢弃上传正文，默认单次读取缓冲 64 KiB，不持有完整输入，可用 `--fixture-read-buffer-kib` 在 1–64 KiB 内指定。负载端 Go 并行度默认为 2（`--helper-gomaxprocs`），fixture 默认为 4（`--fixture-gomaxprocs`）；两组各角色的设置保持一致并记录到环境报告，不改变网关 Worker 或 Observer 并行度。短时工具测试不能替代 60 秒长流下的负载端与 fixture 吞吐验证。

`rss.jsonl` 从 Envoy 进程的 `/proc/<pid>/status` 读取 VmRSS，并单独记录 CPU 时间和主机内存余量。启动时通过一次 Docker inspect 定位宿主机 PID，随后直接读取 `/proc` 并校验进程启动时间，避免频繁 docker exec 的开销与超时；已对照验证该值与容器 `/proc/1/status` 一致。`result.json` 同时报告两组峰值之差、按经过时间对齐的最大差值、稳定阶段中位数和排空值。

**2048 MiB 限制针对增量：`ΔRSS(t) = RSS_启用插件(t) − RSS_不安装插件(t)`，不是启用组的 RSS 总量。** 例如基线 12 GiB、启用组 13.5 GiB 时，增量 1.5 GiB，在预算内；启用组总 RSS 高于 2 GiB 本身不构成失败。预算包含插件产生的 Wasm 与 native 开销。逻辑额度不是 RSS；测试也不把容器 working set 当作 RSS。

负载无效时 `rss_evaluation_valid=false`、`rss_within_budget=null`；观测到的局部差值通过 `sampled_rss_comparison_within_budget` 单独保留。早期报告只有 `rss_within_budget` 时，必须连同两组 `capacity_load_valid` 和整轮 `passed` 阅读，不能将局部样本误报为目标预算通过。

每个客户端请求设置独立 `x-client-request-id`，通过 `logical_request_id` 对账；网关 `x_request_id` 仍独立保存。这样 Envoy 对 UUID tracing 标志的改动不会造成测试误判缺行。

Doris 验证每个已保存结果的 ID 恰有两类事件各一条、有效终态、完整观察、request_model=null、正确 response_model、准确 input/output 以及资格。验证前还等待三分区 Kafka 已提交 lag 为零并保留 offset 证据，避免中止测试中大量无客户端结果的 request_started 提前满足行数等待。服务端明确省略 usage 时要求 null/unknown、missing_usage，并拒绝 transport_lost/missing_end 等采集损失混入此场景。业务错误、缺失、重复、未知用量或采集异常都会失败。负载被强制结束、客户端结果不完整时，局部对账通过也不代表全量完整率。

容量通过还要求完整目标流量及四档输入占比、稳定阶段实际接收平均至少目标的 99%、服务端活跃流峰值至少目标并发的 90%，以及 100% 对账和 RSS 增量达标。降低 QPS、预热或稳定时长可以作开发诊断，但参数低于 200/60/300 时不会判定当前容量目标通过。生产同规格容量仍需单独验收，报告不会将本地通过自动标为生产通过。此前 1000 QPS 与旧分布的报告保留为历史结果，不套用新的验收条件重新标记。

Consumer/Doris 在网关停止后排空，默认等待上限为 900 秒，可通过 `--audit-timeout` 指定。该窗口独立于 60 秒预热和 300 秒业务稳定时段；延长离线对账等待不会放宽业务吞吐、完整性或 RSS 的验收要求。若最终仍未排空则失败，不能将未消费记录直接归为丢失。

主机可用内存不足 512 MiB 时，默认停止负载并标记本轮失败，保留原目标、已发请求和样本；这属于本地资源边界，不构成容量通过。该工具不修改既有 kind 资源；容量运行前应先清理已完成的、具有本项目所有权的 Kubernetes E2E 资源，避免同时运行两套 Doris。完整 E2E 使用 `make k8s-test`；源码/竞态检查、Kubernetes 故障回归和容量对照分别记录。

故障用例使用同一个运行中的网关，10 个请求/并发 2/5 秒 SSE。首批 2 个请求中途重启 Observer，要求 10 个业务响应全部完整；受故障影响的 2 个观察允许漏采并单独保存证据，随后 8 个观察必须完整且用量正确。故障豁免不应用于正常回归或容量场景。

### 同一 VM 的多轮内存诊断

```sh
make build capacity-build
python3 scripts/collection_memory_soak.py --workers 8 --connections 64 --waves 3 --qps 100 --seconds 60
```

工具将当前插件复制到独立输出目录，仅在副本中增加堆统计和主动 GC 控制入口；不替换 dist 发布 Wasm，不修改 SDK。三轮使用同一 Envoy 进程及 Worker VM，60 秒响应及四档上下文分布保持不变；每轮结束后再记录各 Worker 的 GC 前后堆、固定批缓冲容量及进程 RSS。100 QPS 为默认归因负载，不代表 200 QPS 容量达标。主动 GC 的 RSS 不参与正式预算判定，正式容量仍使用原始发布 Wasm 的无插件/启用对照。

输出保存每轮请求结果、RSS、Worker 统计和诊断源码；开始前确认没有其他压测占用本机。工具只清理自身带随机标记的容器和进程。

### 服务和客户身份回归

- make test 覆盖四种 URI 组合、查询故障不回退、无密钥的 Istio cluster 解析、单名规则和独立缓存。
- make test-standalone-auth 需要 grpcio-tools。test_observed_identity 用真实 Envoy 检查 gRPC 开始帧的入口服务、供应商和客户，连续请求验证客户字段不会串用。test_observed_istio_cluster_identity 移除三个插件的独立 VM 身份，使用 istio/proxyv2:1.13.5 和 Istio 格式的路由 cluster，验证认证、采集与限流。该用例不涉及 Istio 控制面。
- 独立双池 TestStandaloneDoris 校验入口服务名称与配置 ID 的对应关系。Istio 使用 coexistence 组验证检查、扣账和故障放行。
- make summary-test 在独立 Doris 测试库验证 ID 不变而名称改变时日、月分组均拆开。
