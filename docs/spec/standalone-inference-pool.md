# 独立 Envoy 推理服务池

[独立部署入口](../standalone-deployment.md)默认使用 DNS，传入 `--enable-epp` 启用池级单活 EPP。Flow Control 和可信优先级仍为设计。保留既有 Istio 部署及其测试版本。

按[两步实现计划](plan/standalone-inference-pool.md)交付。第一步仅部署独立 Envoy、Observer 和 Counter Service，模型 Headless Service 通过标签选出就绪 Pod，Envoy 使用 STRICT_DNS 和 LEAST_REQUEST 直接转发。第二步按池启用 EPP，第一步的发现和转发路径继续用于回退。两步共用入口身份与存储。

## 部署边界

每份池配置生成一组 Kubernetes 1.22 原生资源及 Envoy、EPP 和应用配置。池配置是部署工具的输入文件。集群无需 Istio、Gateway API、推理相关 CRD 或额外的 xDS 服务。每池有独立入口 Service、网关工作负载和模型 Headless Service。仅第二步增加 EPP Service 和 EPP 工作负载。下图为启用 EPP 后的拓扑。

```text
池入口 Service
  ├─ 网关 Pod 0  Envoy + Observer + Counter Service ─┐
  └─ 网关 Pod 1  Envoy + Observer + Counter Service ─┴─ ext_proc → 池内 EPP Service → 活跃 EPP
                 Envoy ─────────────────────────────────────────→ 选定的推理 Pod
```

- 网关使用 StatefulSet，每个 Observer 用独立的 emptyDir 保存 SQLite，Pod 重建时未投递数据会丢失。采集与限流 Wasm 在 Envoy 内运行，分别通过本机 gRPC 和 HTTP 调用本副本服务。各池共用 Redis 与 Doris，保留 Observer 直写和已有 Kafka 链路。
- 同池所有 Envoy 使用同一活跃 EPP，网关扩缩容不改变队列数。首版建议单副本 EPP Deployment 配合 Recreate，更新期间走回退。EPP Service 只选择本池就绪 EPP。单副本不保证故障切换或网络分区下的严格互斥。引入热备时须验证旧主停止接收存量 gRPC 连接上的新调用。
- EPP 的排队与调度状态在进程内。共享 Redis 不恢复队列。入口并发租约覆盖排队及执行，允许的排队时间必须小于代理和调用方的剩余超时预算。禁止自动重放已下发的请求或驱逐在途 SSE。

## 版本与配置

独立模式以 [llm-d-router v1.1.0 Standalone Service 模式](https://github.com/llm-d/llm-d-router/blob/v1.1.0/README.md) 为对齐基线。采用上游同版本代理配置，自行渲染原生资源。本机选址监听器的请求及响应 ext_proc 正文模式均为 FULL_DUPLEX_STREAMED。实际模型响应由主监听器直接传回。锁定镜像前验证实际构建包含 ext_proc、所需 Wasm 运行时、ECDS 及透传默认过滤器。独立镜像版本单独维护，不替换 Istio 代理。

[v1.1.0 Standalone 模板](https://github.com/llm-d/llm-d-router/blob/v1.1.0/config/charts/llm-d-router-standalone/values.yaml#L652) 默认使用 `docker.io/envoyproxy/envoy:distroless-v1.40.2`。以此作为独立模式联调候选，最低兼容版本未确定。

## 标签选择与实例变更

每池以模型所在命名空间、Pod 标签等值选择器和推理端口为成员来源。示例为部署输入片段。

```yaml
upstream:
  namespace: ai
  selector:
    inference-pool: deepseek-v3
  port: 8000
```

第一步只生成 DNS 路径。第二步从同一份非空选择器和端口生成两条发现路径。只修改模型 Pod 标签即可加入或退出。保持等值匹配，多项条件同时成立，避免 EPP 和 Kubernetes Service 的选择范围不同。

- 第二步正常路径沿用 [上游 Deployment 模板](https://github.com/llm-d/llm-d-router/blob/v1.1.0/config/charts/routerlib/templates/_deployment.yaml#L103-L123) 在 `router.inferencePool.create=false` 时的启动参数。EPP 通过 Kubernetes API 监听 Pod，使用[聚合 Ready 条件](https://github.com/llm-d/llm-d-router/blob/v1.1.0/docs/discovery.md#L50-L87)。给 EPP ServiceAccount 授予目标命名空间的 Pod 读取和监听权限。无需自研监听器、共享卷、`endpoints.yaml` 或 `file-discovery`。
- 第一步主路径和第二步回退路径沿用[上游 Headless Service](https://github.com/llm-d/llm-d-router/blob/v1.1.0/config/charts/routerlib/templates/_proxy-fallback-service.yaml)，在模型命名空间设置同一 selector，仅发布就绪实例。Envoy 用 STRICT_DNS 和 LEAST_REQUEST 做回退，独立于 EPP 生命周期。

以下为 EPP Deployment 容器片段，渲染时合入其他启动参数。通过 Downward API 注入 EPP 自身 Pod 名称，显式指定模型命名空间。不得同时传入 `--pool-name`。详见[启动检查与身份解析](https://github.com/llm-d/llm-d-router/blob/v1.1.0/cmd/epp/runner/runner.go#L1110-L1156)。

```yaml
args:
  - --endpoint-selector=inference-pool=deepseek-v3
  - --endpoint-target-ports=8000
  - --pool-namespace=ai
env:
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
  - name: NAMESPACE
    valueFrom:
      fieldRef:
        fieldPath: metadata.namespace
```

[选择器模式启动时](https://github.com/llm-d/llm-d-router/blob/v1.1.0/docs/endpoints_api.md) Pod 缓存可能尚未同步，端点 API 返回 200 和空列表不能证明同步完成。移除标签后，等待 EPP 与 DNS 两侧均收敛，停止接收新请求，已有 SSE 自然结束再停机。两条路径异步更新，须测量摘除延迟。回退池只包含能安全处理该入口请求的实例，硬性模型权限及上下文限制不能依赖 EPP 单独执行。

## 路由与业务身份

网关先执行一次限流和采集，再请求选址。只给 EPP 发送受支持的 JSON 请求正文副本，不复制客户端凭据和调度控制头。主监听器和调度监听器完全分开。后者只监听回环地址，不能连接模型。这样即使 EPP 在收到部分正文后中断，原请求仍可完整转发。额外代价是缓冲和复制，适用路径及大小上限见[部署手册](../standalone-deployment.md#启用池级-epp)。

选址和回退共用同一个入口身份、同一个 STRICT_DNS 集群。通过 Envoy Lua 的 `setUpstreamOverrideHost` 传入目标 IP 和端口，关闭严格模式。只有该集群的可用成员会命中，其他情况由原集群 LEAST_REQUEST 选择。避免使用可指向任意地址的 ORIGINAL_DST。EPP 的错误响应只终止内部选址，模型服务的错误仍原样返回。

EPP 使用 `context-length-aware` 过滤上下文范围，按匹配度、运行请求数、等待队列和 KV Cache 打分。标签范围属于调度优化，安全边界始终是池。同池内所有成员必须满足相同的访问授权和硬性上下文要求。语义选模待接入。

## 标签选择器模式下的 Flow Control 优先级

### 方案与边界

每个推理池由一个活跃 EPP 统一排队。Pod 标签决定哪些实例属于这个池，API Key 的服务等级决定等待请求的下发顺序。多个等级共享池内实例，不预留专属 GPU。入口通过认证和限流后，Envoy 将可信等级和公平调度身份交给 EPP。

v1.1.0 的 [Kubernetes 发现模式](https://github.com/llm-d/llm-d-router/blob/v1.1.0/cmd/epp/runner/runner.go#L1109-L1120) 拒绝 `--objectives-file`，使用 `--endpoint-selector` 时也不启动推理 CRD 控制器。方案采用内置 [qos-contract](https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/framework/plugins/requesthandling/requestheader/qoscontract/README.md) 在请求头阶段映射等级。[Director 在入队前读取插件设置的优先级](https://github.com/llm-d/llm-d-router/blob/v1.1.0/pkg/epp/requestcontrol/director.go#L290-L366)，无需 InferenceObjective 或自定义 EPP 插件。

该插件在 v1.1.0 中[标为 Alpha](https://github.com/llm-d/llm-d-router/blob/v1.1.0/cmd/epp/runner/runner.go#L917-L923)。方案待联调，建议首版默认关闭排队和优先级映射，按池显式启用。启用前须解决队列过载与内部错误的放行问题。

### 认证与请求头

拟在 [API Key 认证](api-key-auth.md) 的授权成功响应中增加可选字符串字段 `priority`，保留 `allowed=true` 和 `reason=authorized`。该字段尚未实现，不改变授权判定规则。

| 认证返回的 priority | x-inference-tier | EPP 优先级 | 适用流量 |
|---|---|---:|---|
| premium | premium | 100 | 高优先级交互 |
| standard | standard | 0 | 普通请求 |
| batch | batch | -10 | 后台任务 |
| 缺失或未知 | standard | 0 | 默认等级 |

1. Envoy 在认证前清除客户端传入的 `x-inference-tier`、`x-llm-d-inference-fairness-id` 和 `x-llm-d-inference-objective` 的全部值。只有可信授权成功结果可以提升等级。认证故障按既有规则放行时使用普通等级，明确拒绝的请求不入队。
2. 认证 Wasm 写入 `x-inference-tier`。对已认证的 Key，将其 SHA-256 摘要写入 `x-llm-d-inference-fairness-id`。缺少可信身份时使用固定公共身份，避免伪造多个身份抢占轮询机会。业务请求头中的明文密钥不用于 EPP 调度或日志。
3. EPP 用 `teamHeader` 读取等级，用独立的 Fairness ID 区分同等级的 Key。只配置少量等级，无需逐个登记 Key。仅变更 Key 的等级时，在认证缓存更新后对新请求生效，已排队的请求保留原等级。新增等级时需要同步更新认证允许值、插件映射和优先级队列。
4. 同池优先下发数值更高的队列。同等级按 Key 轮询，同 Key 内先到先服务。假设池已满，普通请求 C1 先入队，随后两个高等级 Key 分别提交 A1、A2 和 B1。若先轮到 A，释放位置后的顺序为 A1、B1、A2、C1。已运行的普通 SSE 继续执行。持续的高等级流量可能使低等级请求长期等待，按请求轮询也不保证按 Token 或 GPU 时间均分。

### EPP 配置示例

以下是启用方案时合入 EPP 本地 `EndpointPickerConfig` 的片段，保留前述标签选择器启动参数、数据源和实例调度配置。并发、排队时间与内存值仅供联调，按模型、硬件及正文分布压测后确定。

```yaml
featureGates:
  - flowControl

plugins:
  - type: qos-contract
    parameters:
      mode: enforce-limits
      teamHeader: x-inference-tier
      classes:
        - name: premium
          priority: 100
        - name: standard
          priority: 0
        - name: batch
          priority: -10
      defaultTeam:
        class: standard
      teams:
        - id: premium
          class: premium
        - id: standard
          class: standard
        - id: batch
          class: batch
  - type: round-robin-fairness-policy
  - type: fcfs-ordering-policy
  - type: concurrency-detector
    parameters:
      maxConcurrency: 20
      concurrencyMode: requests
      headroom: 0.0

flowControl:
  saturationDetector:
    pluginRef: concurrency-detector
  maxRequests: "500"
  maxBytes: "1Gi"
  defaultRequestTTL: "10s"
  enableEviction: false
  priorityBands:
    - priority: 100
      maxRequests: "250"
      maxBytes: "512Mi"
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy
    - priority: 0
      maxRequests: "200"
      maxBytes: "384Mi"
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy
    - priority: -10
      maxRequests: "50"
      maxBytes: "128Mi"
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy
```

- `qos-contract` 默认的 `report-only` 只记录决策。设置 `enforce-limits` 才应用等级。各团队省略 `maxConcurrency`、`maxPromptTokens`、`maxOutputTokens` 和 `dailyTokens`，保持无限制。禁止在此重复配置 Redis 业务额度。避免同时启用可能覆盖优先级的 `agent-lineage`。
- `concurrency-detector.maxConcurrency` 是每个模型副本的目标执行并发。入口 Counter Service 管理客户并发和 Token 额度，排队期间继续续约。EPP 的队列计数及字节上限仅约束等待请求，不能用来推算进程 RSS 上限。
- 显式关闭在途驱逐。上游 Flow Control 仍可能因队列已满或等待过期返回 429，内部错误也可能返回 500。Envoy 通信故障放行无法覆盖这些显式响应。当前未授权新增过载拒绝策略，不能把上述响应当作有效的业务限流。若无法在确认请求尚未下发时安全降级，应保持排队功能关闭。模型自身返回的错误原样透传。

### 优先级专项验收

| 场景 | 验收依据 |
|---|---|
| 无 CRD 启动 | 使用选择器且不传目标文件，确认 EPP 正常启动、发现就绪实例，并能向三个等级派发请求 |
| 跨网关排队 | 先占满可执行位置，再经两个网关提交不同等级及同等级不同 Key 的请求。以模型实际接收顺序验证优先级、轮询和同 Key 顺序 |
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
