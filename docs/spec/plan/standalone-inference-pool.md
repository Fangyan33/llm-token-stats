# 独立 Envoy 推理服务池实现计划

第一步入口为 `make package DEPLOY_MODE=envoy` 和 `make k8s-test-standalone`。第二步基础调度通过 `PACKAGE_ARGS='--enable-epp'` 打开，优先级排队由 Helm 的 `routing.priority_queue.enabled` 控制，默认关闭。功能边界见[推理服务池规格](../standalone-inference-pool.md)。两步均在 Kubernetes 1.22.17 上独立验收，无需 Istio、推理相关 CRD 或外部 xDS 服务。保留原有 Istio 部署、镜像和测试入口。

| 步骤 | 交付结果 | 实例选择 |
|---|---|---|
| 1. 独立 Envoy | 现有限流、采集及按标签动态调整成员，可独立上线 | Envoy 通过 EDS 发现就绪 Pod 和外部端点，按本代理活跃请求数负载均衡 |
| 2. 集成 EPP | 每池所有网关共享一个活跃 EPP，可按池启停调度 | EPP 选择目标，通信故障时复用第一步的同池路径 |

## 第一步　独立部署限流与采集

### 部署与身份

1. 在 `scripts/` 增加独立渲染入口，按池生成入口 Service、网关 StatefulSet、配置、凭据引用、每个 Pod 独立的 SQLite emptyDir 和成员 ConfigMap。项目资源使用 `llm-token-stats-` 前缀。独立制品单独打包，固定 Envoy 版本 1.40.2。此步不生成 EPP 资源、ext_proc 过滤器、EPP Cluster或相关就绪依赖。
2. 每个网关 Pod 部署 Envoy、Observer、Counter Service 和 Discovery。用 Downward API 提供 Pod 名称和命名空间，渲染 Envoy 节点身份。为两个本机服务分别配置 HTTP 或 gRPC Cluster。各池共用 Redis 和 Doris，凭据来自 Secret。保留 Observer 本地 SQLite、直写 Doris 和可选 Kafka 输出。
3. 复用 `plugins/rate-limiter/`、`plugins/gateway-observer/`，先限流再旁路采集，最后由 Envoy Router 转发。验证本地 Wasm、文件型 ECDS、默认透传及运行异常放行。插件加载错误不能阻塞监听器就绪。保留有界等待、续约释放、共享 gRPC 流和正文分片约束。启用认证后，`plugins/auth/` 在限流前执行。
4. Envoy 使用 `models` 访问模型，用 `observer` 连接本地采集服务。两个 Wasm 从 VM 配置的 `service_name`、`service_port` 获取入口身份，启动时转换成既有 outbound 格式，保持配额和采集归属稳定。Istio 继续按请求读取 `cluster_name`。

### 文件型 EDS

1. 网关镜像内置 `cmd/discovery`。init-eds 在 emptyDir 创建空快照。Discovery 读取单独投射的短期令牌和 CA，按资源版本 List/Watch 指定 ConfigMap 和模型命名空间 Pod，断线后重新列举。只有完整列表可替换缓存。
2. 校验 upstreams.yaml，非法配置和误删保留原规则，显式空列表清空成员。按 Pod 名称或标签筛选就绪实例，每个规则独立指定端口。每 5 秒刷新外部域名，失败时只沿用仍在配置中的域名地址。按 IPv4 和端口去重、排序。未变化时跳过写入。
3. 网关侧生成 ClusterLoadAssignment，临时文件写完后同目录 rename 到 /eds/models.yaml。Envoy 只读挂载目录并监听文件。成员内容不参与工作负载校验和。Discovery 以 IP 和业务端口维护探针，配置相同则复用连续计数。配置变化或摘除时取消原探测，旧结果不能改变新状态。每个副本最多并发 64 个探测。成功和失败跨过阈值时重新计算可用成员，网关和 EPP 均只发布可用端点。
4. 启用 EPP 时在其 Pod 中运行同一 Discovery 程序，写入 /eds/endpoints.yaml。端点名称由地址和端口生成，携带 Pod 标签。两个文件独立收敛，网关只转发给本地 EDS 的可用成员。

临时操作针对现有 Pod。需要在重建后继续生效时，同步管理工作负载 Pod 模板上的池标签，避免改动控制器自身的选择标签。摘除时先去标签，确认所有 Envoy 不再向该实例分配新请求，再等待在途 SSE 结束并停机。

### 第一步验收

- 静态检查渲染结果和离线制品，执行 `make test`、`make wasm` 和目标镜像的 Envoy 配置校验。新增独立 Kubernetes E2E 入口，使用 `kind-kind`，不依赖 Istio 预检。用例及清理命令归入[测试手册](../../testing-guide.md)。
- 对照成员配置、Discovery 日志、每个 Envoy 的上游地址和模型收到的请求，记录加标签、去标签、Ready 变化和 Pod 换 IP 的收敛时间。示例的 5 秒仅为刷新间隔。验证长 SSE 摘除期间不中断，收敛后无新请求进入已摘除实例。
- 单独验证最后一个实例摘除、空池启动、DNS 暂时失败和重新入池。区分成功返回空地址集与解析失败，检查旧地址是否残留。空池应有界返回 503，不能继续命中已摘除实例。若 DNS 失败导致旧地址残留，先解决空池摘除问题再交付。
- 两池各两个网关副本，共用 Redis 和 Doris。核对同池跨副本并发、共享与独立额度、Token 配额、有效拒绝、租约释放、服务归属、请求及响应事件、SQLite 恢复和 Doris 去重。注入 Wasm 加载及运行异常、Observer、Counter Service、Redis、Doris 故障，核对真实上游转发、SSE 完整性及上游错误透传。

## 第二步　集成池级 EPP

1. 原生清单通过 `--enable-epp` 增加单副本 Recreate 的 EPP Deployment 和内部 Service，关闭时移除调用依赖。Helm 常驻单副本 EPP，采用滚动更新，默认路由不调用 EPP。
2. EPP 配置 dataLayer.discovery.endpoints.pluginRef 指向 file-discovery，开启 watchFile。Discovery 使用池专属只读账号，EPP 容器不挂载 Kubernetes 凭据。
3. 回环选址监听器的请求和响应使用 FULL_DUPLEX_STREAMED。主监听器仅对已知长度且不超过 8 MiB 的指定推理请求缓冲正文，通过 Lua httpCall 提交副本，基础超时 2 秒，Helm 启用排队后再加上最大等待时间。模型响应不经 EPP。清除外部指定的目标，校验 EPP 选出的池内实例，Envoy 直接连接目标。正常选址和 EDS 回退共用入口身份，路由重选不能重复限流或采集。EPP 不可达或超时时只对尚未下发的请求回退，禁止重放在途请求。池内硬性权限和上下文限制在回退时仍须成立。
4. 接入上下文长度过滤、实例运行数、等待队列和 KV Cache 负载打分。Helm 依照[优先级方案](../standalone-inference-pool.md#标签选择器模式下的-flow-control-优先级)接入可信等级、qos-contract 和 Flow Control。等级由认证 Wasm 或可信入口提供。优先级排队默认关闭，先验证主动拒绝和内部故障处理。语义选模按需接入，限制在已授权模型内。

### 第二步验收

- 重跑第一步用例。分别在正常选址和强制回退下验证同一选择器、Ready 和摘除效果，覆盖 EPP 缓存启动、网关扩缩容和 EPP 重启。确认同一请求仅占一次额度、生成一组事件且至多转发一次。
- 构造不同上下文和实例负载，以模型实际接收记录核对选址。跨网关制造排队，根据 [EPP 出队日志](../../verification/standalone-epp-queue.md)验证高等级优先、同等级按 Key 轮询、排队续约、客户端取消及无在途驱逐。分别测试队列满、等待超时、显式错误与通信故障。
- 对照两步的吞吐、首 Token 延迟、排队时间和各容器 RSS。验证按池关闭 EPP 后仍能通过第一步路径转发，其他池不受影响。每次 E2E 留存诊断并清理本次创建的命名空间。
