# 独立 Envoy 推理服务池实现计划

第一步入口为 `make package DEPLOY_MODE=envoy` 和 `make k8s-test-standalone`。第二步基础调度通过 `PACKAGE_ARGS='--enable-epp'` 打开，优先级排队待实现。功能边界见[推理服务池规格](../standalone-inference-pool.md)。两步均在 Kubernetes 1.22.17 上独立验收，无需 Istio、推理相关 CRD 或外部 xDS 服务。保留原有 Istio 部署、镜像和测试入口。

| 步骤 | 交付结果 | 实例选择 |
|---|---|---|
| 1. 独立 Envoy | 现有限流、采集及按标签动态调整成员，可独立上线 | Envoy 通过 DNS 发现就绪 Pod，按本代理活跃请求数负载均衡 |
| 2. 集成 EPP | 每池所有网关共享一个活跃 EPP，可按池启停调度 | EPP 选择目标，通信故障时复用第一步的同池路径 |

## 第一步　独立部署限流与采集

### 部署与身份

1. 在 `scripts/` 增加独立渲染入口，按池生成入口 Service、网关 StatefulSet、配置、凭据引用、每副本 SQLite PVC 和模型 Headless Service。项目资源使用 `llm-token-stats-` 前缀。独立制品单独打包，固定 Envoy 候选版本 1.40.2。此步不生成 EPP 资源、ext_proc 过滤器、EPP Cluster、Pod 监听权限或相关就绪依赖。
2. 每个网关 Pod 部署 Envoy、Observer、Counter Service。用 Downward API 提供 Pod 名称和命名空间，渲染 Envoy 节点身份。为两个本机服务分别配置 HTTP 或 gRPC Cluster。各池共用 Redis 和 Doris，凭据来自 Secret。保留 Observer 本地 SQLite、直写 Doris 和可选 Kafka 输出。
3. 复用 `plugins/rate-limiter/`、`plugins/gateway-observer/`，先限流再旁路采集，最后由 Envoy Router 转发。验证本地 Wasm、文件型 ECDS、默认透传及运行异常放行。插件加载错误不能阻塞监听器就绪。保留有界等待、续约释放、共享 gRPC 流和正文分片约束。无需等待新增认证功能。
4. 用入口 Service 的命名空间、名称和 Service port 构造 `pkg/upstreamservice` 可解析的逻辑 Cluster 名。例如入口为 `ai/llm-token-stats-deepseek:8080`，Cluster 名为 `outbound|8080||llm-token-stats-deepseek.ai.svc.cluster.local`。连接地址单独指向下述模型发现域名和模型端口，避免回到网关自身。不同池使用不同入口 Service，升级前后保持限流键和采集服务归属稳定。

### 无 EPP 的标签发现

池配置的 `upstream.namespace`、`selector`、`port` 是唯一成员配置。选择器不能为空，多项标签同时匹配。生成下列[带选择器的 Headless Service](https://kubernetes.io/docs/concepts/services-networking/service/#with-selectors)，只选择本命名空间的模型 Pod。入口 Service 单独选择网关 Pod。

```yaml
apiVersion: v1
kind: Service
metadata:
  name: llm-token-stats-deepseek-models
  namespace: ai
spec:
  clusterIP: None
  publishNotReadyAddresses: false
  selector:
    inference-pool: deepseek-v3
  ports:
    - name: http
      port: 8000
      targetPort: 8000
```

Kubernetes 维护 EndpointSlice，集群 DNS 发布就绪 Pod 地址。Envoy 使用 [STRICT_DNS](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/service_discovery#strict-dns) 刷新成员，每个 IP 独立参与 LEAST_REQUEST。DNS 提供地址，连接端口直接使用模型监听端口。示例中的集群域名由部署配置渲染。

```yaml
name: outbound|8080||llm-token-stats-deepseek.ai.svc.cluster.local
type: STRICT_DNS
connect_timeout: 2s
lb_policy: LEAST_REQUEST
dns_refresh_rate: 5s
load_assignment:
  cluster_name: outbound|8080||llm-token-stats-deepseek.ai.svc.cluster.local
  endpoints:
    - lb_endpoints:
        - endpoint:
            address:
              socket_address:
                address: llm-token-stats-deepseek-models.ai.svc.cluster.local.
                port_value: 8000
```

在测试命名空间中，对同一个就绪 Pod 依次执行以下操作，每次收敛后检查真实请求命中的实例。

```bash
kubectl -n ai label pod deepseek-001 inference-pool=deepseek-v3
kubectl -n ai label pod deepseek-001 inference-pool-
```

临时操作针对现有 Pod。需要在重建后继续生效时，同步管理工作负载 Pod 模板上的池标签，避免改动控制器自身的选择标签。摘除时先去标签，确认所有 Envoy 不再向该实例分配新请求，再等待在途 SSE 结束并停机。

### 第一步验收

- 静态检查渲染结果和离线制品，执行 `make test`、`make wasm` 和目标镜像的 Envoy 配置校验。新增独立 Kubernetes E2E 入口，使用 `kind-kind`，不依赖 Istio 预检。用例及清理命令归入[测试手册](../../collection-testing.md)。
- 对照 EndpointSlice、DNS、每个 Envoy 的上游地址和模型收到的请求，记录加标签、去标签、Ready 变化和 Pod 换 IP 的收敛时间。示例的 5 秒仅为刷新间隔。验证长 SSE 摘除期间不中断，收敛后无新请求进入已摘除实例。
- 单独验证最后一个实例摘除、空池启动、DNS 暂时失败和重新入池。区分成功返回空地址集与解析失败，检查旧地址是否残留。空池应有界返回 503，不能继续命中已摘除实例。若 DNS 失败导致旧地址残留，先解决空池摘除问题再交付。
- 两池各两个网关副本，共用 Redis 和 Doris。核对同池跨副本并发、共享与独立额度、Token 配额、有效拒绝、租约释放、服务归属、请求及响应事件、SQLite 恢复和 Doris 去重。注入 Wasm 加载及运行异常、Observer、Counter Service、Redis、Doris 故障，核对真实上游转发、SSE 完整性及上游错误透传。

## 第二步　集成池级 EPP

1. 按池增加 EPP Deployment 和内部 Service，首版单副本 Recreate。所有网关通过 ext_proc 访问同一活跃 EPP。保留第一步的 Headless Service 与 DNS Cluster。关闭 EPP 时恢复第一步完整配置，不保留调用或启动依赖。
2. 将同一份标签选择器和模型端口渲染为 EPP 的 `--endpoint-selector`、`--endpoint-target-ports`、`--pool-namespace`，注入 Pod 身份并授予目标命名空间 Pod 只读权限。无需自研发现模块或同步端点文件。
3. 回环选址监听器的请求和响应使用 FULL_DUPLEX_STREAMED。主监听器仅对已知长度且不超过 8 MiB 的指定推理请求缓冲正文，通过 Lua httpCall 提交副本，超时 2 秒。模型响应不经 EPP。清除外部指定的目标，校验 EPP 选出的池内实例，Envoy 直接连接目标。正常选址和 DNS 回退共用入口身份，路由重选不能重复限流或采集。EPP 不可达或超时时只对尚未下发的请求回退，禁止重放在途请求。池内硬性权限和上下文限制在回退时仍须成立。
4. 接入上下文长度过滤、实例运行数、等待队列和 KV Cache 负载打分。后续依照[优先级方案](../standalone-inference-pool.md#标签选择器模式下的-flow-control-优先级)接入可信等级、qos-contract 和 Flow Control。认证等级依赖单独的认证能力。优先级排队默认关闭，先验证主动拒绝和内部故障处理。语义选模按需接入，限制在已授权模型内。

### 第二步验收

- 重跑第一步用例。分别在正常选址和强制回退下验证同一选择器、Ready 和摘除效果，覆盖 EPP 缓存启动、网关扩缩容和 EPP 重启。确认同一请求仅占一次额度、生成一组事件且至多转发一次。
- 构造不同上下文和实例负载，以模型实际接收记录核对选址。跨网关制造排队，验证高等级优先、同等级按 Key 轮询、排队续约、客户端取消及无在途驱逐。分别测试队列满、等待超时、显式错误与通信故障。
- 对照两步的吞吐、首 Token 延迟、排队时间和各容器 RSS。验证按池关闭 EPP 后仍能通过第一步路径转发，其他池不受影响。每次 E2E 留存诊断并清理本次创建的命名空间。
