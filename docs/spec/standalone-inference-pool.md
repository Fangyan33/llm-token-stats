# 独立 Envoy 推理服务池

[独立 Envoy 推理池](../standalone-deployment.md)已实现文件型 EDS、池级 EPP 和可选认证。两种部署方式共用入口身份和存储，调度配置不同。

| 部署方式 | 默认路由 | EPP 与优先级排队 |
| --- | --- | --- |
| 原生离线清单 | Envoy LEAST_REQUEST | 默认不部署 EPP，加 `--enable-epp` 启用固定权重调度，不提供优先级排队 |
| [Helm Chart](../../helm/standalone-envoy/README.md) | `routing.strategy: least_request` | 始终部署 EPP，可独立选择路由策略和启用 `routing.priority_queue.enabled`，排队默认关闭 |

代码入口和验收场景见[实现计划](plan/standalone-inference-pool.md)。

## 部署边界

每份池配置生成一组 Kubernetes 1.22 原生资源及 Envoy、EPP 和应用配置。池配置是部署工具的输入文件。集群无需 Istio、Gateway API、推理相关 CRD 或额外的 xDS 服务。每池有独立入口 Service、网关工作负载和成员 ConfigMap。部署 EPP 时增加 EPP Service 和 EPP 工作负载。下图为启用 EPP 后的拓扑。

```text
池入口 Service
  ├─ 网关 Pod 0  Envoy + Observer + Counter Service + Discovery ─┐
  └─ 网关 Pod 1  Envoy + Observer + Counter Service + Discovery ─┴─ ext_proc → 池内 EPP Service → 活跃 EPP
                 Envoy ─────────────────────────────────────────→ 选定的推理端点
```

- 网关使用 StatefulSet，每个 Observer 用独立的 emptyDir 保存 SQLite，Pod 重建时未投递数据会丢失。采集与限流 Wasm 在 Envoy 内运行，分别通过本机 gRPC 和 HTTP 调用本副本服务。各池共用 Redis 与 Doris，保留 Observer 直写和已有 Kafka 链路。
- 同池所有 Envoy 共享一个 EPP Service。EPP Deployment 期望副本数为 1。原生清单使用 Recreate，更新期间走回退。Helm 使用 RollingUpdate，更新期间可能短暂并存两个实例，各自的队列互相独立，旧队列不会迁移。
- EPP 的排队与调度状态在进程内。共享 Redis 不恢复队列。入口并发租约覆盖排队及执行，允许的排队时间必须小于代理和调用方的剩余超时预算。禁止自动重放已下发的请求或驱逐在途 SSE。

## 版本与配置

独立模式以 [llm-d-router v1.1.0 Standalone Service 模式](https://github.com/llm-d/llm-d-router/blob/v1.1.0/README.md) 为对齐基线。采用上游同版本代理配置，自行渲染原生资源。本机选址监听器的请求及响应 ext_proc 正文模式均为 FULL_DUPLEX_STREAMED。实际模型响应由主监听器直接传回。[独立网关镜像](../../deploy/standalone/Dockerfile)以 `envoyproxy/envoy:distroless-v1.40.2` 为基础，内置认证、限流和采集 Wasm，通过文件型 ECDS 加载。Istio 代理版本保持独立。

## 标签选择与实例变更

每池以独立 ConfigMap 的 upstreams.yaml 为唯一成员配置，详见[成员管理](../standalone-deployment.md#成员管理与验证)。无需管理 API。Pod 支持指定名称或一组等值标签和监听端口，要求处于 Ready 且未进入删除流程。外部服务支持 IPv4、域名和端口。不同规则同时生效，相同 IP 和端口只保留一个端点。Pod 标签用于上下文调度。

Discovery 只读监听模型命名空间的 Pod 和网关命名空间的指定 ConfigMap。各网关通过文件型 EDS 热更新，EPP 通过 [file-discovery](https://github.com/llm-d/llm-d-router/blob/v1.1.0/docs/discovery.md#file-discovery-plugin) 热更新。各副本异步收敛。删除成员后等待所有网关停止分配新请求，再等 SSE 自然结束。业务请求不能重放。无有效成员时返回 503。

各 Discovery 为每个 IP 和业务端口独立维护探针状态。Pod 规则及外部服务规则均可配置 health_check，省略或禁用时不主动探测。HTTP 使用指定路径，TCP 仅检查连接。探针端口、间隔、超时、成功和失败阈值均可独立设置。主动探测与 Pod Ready、EPP 自身 gRPC 检查互相独立。各副本只发布健康或无需探测的成员，EPP 返回的目标须由网关根据本地可用成员确认。回退池只包含能安全处理该入口请求的实例，硬性模型权限及上下文限制不能依赖 EPP 单独执行。

## 路由与业务身份

网关按顺序执行可选认证、限流和采集，再按路由配置决定是否请求 EPP。只给 EPP 发送受支持的 JSON 请求正文副本，不复制客户端凭据和调度控制头。主监听器和调度监听器完全分开。后者只监听回环地址，不能连接模型。这样即使 EPP 在收到部分正文后中断，原请求仍可完整转发。额外代价是缓冲和复制，适用路径及大小上限见[部署手册](../standalone-deployment.md#启用池级-epp)。

选址和回退共用同一个入口身份、同一个 EDS 集群。通过 Envoy Lua 的 `setUpstreamOverrideHost` 传入目标 IP 和端口，关闭严格模式。只有该集群的可用成员会命中，未命中时由原集群选址。原生清单使用 LEAST_REQUEST。Helm 的 `least_request` 使用最少请求，其余策略回退到轮询。避免使用可指向任意地址的 ORIGINAL_DST。EPP 的错误响应只终止内部选址，模型服务的错误仍原样返回。

原生清单的 EPP 使用 `context-length-aware` 过滤上下文范围，按匹配度、运行请求数、等待请求数和 KV Cache 以 8、4、2、1 的权重评分。Helm 另支持单项评分和自定义权重。选择原生最少请求或轮询时，由 Envoy 选址，只有开启排队才调用 EPP。标签范围属于调度优化，安全边界始终是池。同池内所有成员必须满足相同的访问授权和硬性上下文要求。语义选模待接入。

## 标签选择器模式下的 Flow Control 优先级

### 方案与边界

每个推理池由一个活跃 EPP 统一排队。成员 ConfigMap 决定哪些实例属于这个池，API Key 的服务等级决定等待请求的下发顺序。多个等级共享池内实例，不预留专属 GPU。入口通过认证和限流后，Envoy 将可信等级和公平调度身份交给 EPP。

方案采用内置 [qos-contract](https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/framework/plugins/requesthandling/requestheader/qoscontract/README.md) 在请求头阶段映射等级。[Director 在入队前读取插件设置的优先级](https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/requestcontrol/director.go#L290-L366)，无需 InferenceObjective 或自定义 EPP 插件。

该插件在 v1.1.0 中[标为 Alpha](https://github.com/llm-d/llm-d-router/blob/v1.1.0/cmd/epp/runner/runner.go#L917-L923)。[Kind 实测](../verification/standalone-epp-queue.md)验证了 EPP 出队顺序。多个网关并行转发时，模型接收顺序可能不同。

### 认证与请求头

[API Key 认证](api-key-auth.md) 的授权成功响应（`allowed=true` 且 `reason=authorized`）支持可选字符串字段 `inference_tier`。等级仅影响排队，不改变授权判定。

| 认证返回的 inference_tier | x-inference-tier | EPP 优先级 | 适用流量 |
|---|---|---:|---|
| high | high | 100 | 高优先级交互 |
| middle | middle | 0 | 普通请求 |
| low | low | -10 | 后台任务 |
| 缺失或未知 | middle | 0 | 默认等级 |

1. 启用认证时，Envoy 在认证前清除客户端传入的 `x-inference-tier` 和 `x-llm-d-inference-fairness-id`。调度 Lua 还会清除 `x-llm-d-inference-objective`。只有可信授权成功结果可以提升等级。认证故障按既有规则放行时使用普通等级，明确拒绝的请求不入队。
2. 认证 Wasm 写入 `x-inference-tier`。对已认证的 Key，将其 SHA-256 摘要写入 `x-llm-d-inference-fairness-id`。缺少可信身份时使用固定公共身份，避免伪造多个身份抢占轮询机会。业务请求头中的明文密钥不用于 EPP 调度或日志。
3. EPP 用 `teamHeader` 读取等级，用独立的 Fairness ID 区分同等级的 Key。只配置少量等级，无需逐个登记 Key。仅变更 Key 的等级时，在外部认证服务返回新等级后对新请求生效，已排队的请求保留原等级。Chart 和认证 Wasm 只支持 high、middle、low 三个等级，优先级数值可以调整且不得重复。
4. 同池优先下发数值更高的队列。同等级按 Key 轮询，同 Key 内先到先服务。假设池已满，普通请求 C1 先入队，随后两个高等级 Key 分别提交 A1、A2 和 B1。若先轮到 A，释放位置后的顺序为 A1、B1、A2、C1。已运行的普通 SSE 继续执行。持续的高等级流量可能使低等级请求长期等待，按请求轮询也不保证按 Token 或 GPU 时间均分。

### EPP 配置示例

以下 Helm values 启用优先级排队，其余队列参数使用 Chart 默认值。若关闭内置认证，必须由可信入口覆盖等级和公平调度身份头，并限制客户端直连网关。

```yaml
routing:
  priority_queue:
    enabled: true
    max_wait_seconds: 10
    max_requests: 500
    queue_depth_threshold: 5
    kv_cache_threshold: 0.8
    priorities:
      high: 100
      middle: 0
      low: -10
```

[插件模板](../../helm/standalone-envoy/files/plugins.yaml)使用 `qos-contract` 映射等级，使用 `utilization-detector` 根据等待请求数和 KV Cache 利用率判断饱和度。EPP 每 500 ms 抓取一次实例指标。队列总容量默认 500 个请求、1 GiB，关闭在途驱逐。入口 Counter Service 独立管理并发和 Token 额度。

[路由模板](../../helm/standalone-envoy/files/routes.yaml)给选址调用预留 2 秒，开启排队时再加上最大等待时间。队列满、等待超时或内部选址失败时，网关回退到池内原生策略，回退请求可能先于排队请求到达模型。模型自身的错误原样透传。

### 优先级专项验收

| 场景 | 验收依据 |
|---|---|
| 无 CRD 启动 | 使用选择器且不传目标文件，确认 EPP 正常启动、发现就绪实例，并能向三个等级派发请求 |
| 跨网关排队 | 先占满可执行位置，再经两个网关提交不同等级及同等级不同 Key 的请求。以 EPP 出队日志验证优先级、轮询和同 Key 顺序，另核对模型实际接收次数和顺序 |
| 可信等级 | 伪造或重复内部头无法提权。缺失、未知等级和认证故障放行均落到普通等级。动态调整 Key 后只改变新请求 |
| 额度和指标 | 对照 `llm_d_epp_qos_contract_decisions_total` 的 served_class、模型接收记录及 Redis 租约，确认插件没有额外降级或拒绝，排队与执行只占一次入口额度 |
| 故障及长流 | 覆盖队列满、等待过期、EPP 超时和重启、客户端取消。验证无重复转发、无租约泄漏、无在途驱逐，区分 EPP 错误、有效策略拒绝和模型自身错误 |

## 验收范围

在 Kubernetes 1.22.17 无 Istio、无推理 CRD 环境分步执行真实转发验证。以下为完整范围，涉及 EPP 的用例在第二步执行。

- 两池共用 Redis、Doris，每池两个网关副本。验证同池跨副本共享额度、异池隔离、用量归属及单活调度。
- 加标签、去标签、Ready 切换、空池恢复、监听重连，分别检查 EPP 与回退实际命中的 Pod，覆盖摘除期间长 SSE。
- 注入 EPP 停机、超时、恢复和显式错误，区分新请求、排队请求和已下发请求。验证无跨池、无重复转发、无在途驱逐。
- 验证 Wasm 缺失、损坏、初始化失败、运行异常、Observer、Counter Service、Redis、Doris 故障下的真实转发，以及有效限流拒绝和上游错误透传。采集和限流依赖不可用不得使所有入口退出就绪。
- 压测大正文、长 SSE、队列容量和滚动更新。分别报告 Envoy、EPP、Observer 的 RSS、首 Token 延迟和额外排队时间。
