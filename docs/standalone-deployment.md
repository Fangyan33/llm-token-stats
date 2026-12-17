# 独立 Envoy 推理池部署

适用于 Kubernetes 1.22.17。每个池有一个入口 Service、一个模型 Headless Service、一个 StatefulSet。每个副本在同一 Pod 内运行 Envoy、Observer、Counter Service。Envoy 1.40.2 镜像内置认证、限流、采集三个 Wasm，分别通过本地文件 ECDS 加载，未加载时用 Lua 透传。默认关闭 EPP，启用后也无需 Istio 或推理 CRD，离线清单不提供 TLS 或优先级排队。仅向可信网络开放入口。

## 制作与导入

在源码目录执行下列命令。也可使用环境变量 `DEPLOY_MODE=envoy make package` 或 `PACKAGE_ARGS="--mode envoy"`。省略模式默认生成 Istio 包。输出目录必须为空。

```sh
make package DEPLOY_MODE=envoy PACKAGE_DIR=dist/envoy \
  PACKAGE_ARGS='--namespace metering --pool-name deepseek --model-namespace ai --model-label inference-pool=deepseek --model-port 8000 --replicas 2 --include-dependency-images'
```

认证默认关闭。在 PACKAGE_ARGS 中追加 `--auth-host auth.metering.svc.cluster.local --auth-port 8080` 即可启用外部 HTTP 认证，服务端需自行提供。插件先于限流和采集调用 `POST /authorize`，超时 100 ms。上述 deepseek 池的认证请求使用 `"service": "metering/llm-token-stats-pool-deepseek"`，不传端口或 Cluster。插件加载失败、配置不可用及服务故障均放行，请通过已知应拒绝的请求验证认证生效。

从这里起在制品根目录操作。执行 `sha256sum -c SHA256SUMS`，再用 `docker load -i images/images.tar` 导入，并将镜像同步至所有目标节点或内网仓库，使用仓库时同步修改清单镜像地址。默认归档网关、Observer、Counter Service、Consumer 和 usage-worker。Redis、Doris 和可选 Kafka 需按 manifest.json 的 external_images 另行提供，加上示例中的依赖开关可一并归档。

## 首次部署

以下命令按默认池 default、命名空间 metering 编写。示例单节点 Doris 仅用于新环境，已有 Redis 和 Doris 时请复用原服务和 Secret，核对地址、库名、账号和表结构，跳过对应的基础设施与初始化步骤。不要覆盖既有凭据。网关及共享服务放在同一命名空间，模型可在另一个已存在的命名空间。Doris、Redis 等持久化存储需提供默认 StorageClass 或通过 --storage-class 指定。

```sh
kubectl apply -f 00_nstruction/00-namespace.yaml
# 仅首次部署新 Redis 时创建，文件内容为无换行的随机密码
kubectl -n metering create secret generic rate-limiter-redis-secret --from-file=redis-password=/path/to/password
kubectl apply -f 00_nstruction/10-doris.yaml
kubectl apply -f 00_nstruction/11-redis.yaml
kubectl apply -f 00_nstruction/20-doris-migrations.yaml
kubectl apply -f 00_nstruction/30-doris-init.yaml
kubectl -n metering wait --for=condition=complete job/llm-token-stats-doris-init --timeout=20m
kubectl apply -f 01_application/10-rbac.yaml
kubectl apply -f 01_application/20-config.yaml
kubectl apply -f 01_application/40-applications.yaml
kubectl apply -f 01_application/50-usage-worker.yaml
kubectl -n metering rollout status statefulset/llm-token-stats-pool-default
```

默认 Observer 本地 SQLite 落盘后直写 Doris。切换 Kafka 前先部署 options/kafka 的 10 至 40 清单并确认 Kafka 初始化完成、Consumer 就绪，再应用 50-observer.yaml 并重启使用该配置的所有池。不同池复用同一组 Redis、Doris 和 Observer 连接配置。新增池时使用唯一 --pool-name，只部署新包的 01_application/40-applications.yaml。推理池 StatefulSet 不申请 PVC，Observer 的 SQLite 使用每个 Pod 独立的 emptyDir，--observer-storage 仅用于 Istio 模式。容器重启保留文件，Pod 删除、重建或滚动升级会丢失尚未投递的记录。

旧版带 volumeClaimTemplates 的 StatefulSet 无法原地移除该字段。建议先部署新池并切换流量，等待旧池请求结束、积压投递完成后再下线。需要沿用原名时，在维护窗口排空后重建 StatefulSet。旧 PVC 不会被新 Pod 使用，单独确认数据后再处理。

## 成员管理与验证

默认选择与网关同命名空间、标签为 inference-pool=default 的就绪 Pod。省略 --model-label 时标签值跟随 --pool-name。多次传入 --model-label 表示同时满足。端口为模型 Pod 实际监听端口。请使用独立的成员标签，不要修改模型控制器自身选择器。需要重建后保留的标签请写入模型工作负载模板。

```sh
kubectl -n metering label pod model-0 inference-pool=default
kubectl -n metering get endpointslice -l kubernetes.io/service-name=llm-token-stats-pool-default-models
kubectl -n metering port-forward service/llm-token-stats-pool-default 18080:8080
```

在另一终端请求 127.0.0.1:18080，使用合法 DNS Host 和 POST /v1/chat/completions 检查真实响应。模型端和网关端都需检查。Envoy 通过 STRICT_DNS 每 5 秒刷新地址，按本代理活跃请求数选择实例。执行 `kubectl -n metering label pod model-0 inference-pool-` 摘除，等待 DNS 缓存和所有代理收敛，确认不再有新请求后等已有流结束，再停机。DNS 失败时可能保留旧地址，不能仅按固定秒数判断摘除完成。

Envoy 路由引用 `models`，采集插件连接 `observer`。认证、采集和限流插件的 `vm_config.configuration.value` 必须指定同一入口 Service。即使模型在其他命名空间或监听其他端口，也要使用推理池入口的命名空间和端口。

```yaml
upstream_service: metering/llm-token-stats-pool-default
upstream_port: 8080
```

升级时配套更新网关镜像和清单，旧镜像无法识别新的服务身份配置。限流规则使用入口身份 `metering/llm-token-stats-pool-default` 和端口 8080，Token 规则只使用服务名和 Key 摘要。管理端仅监听 Pod 回环地址，可由授权管理员执行 `kubectl -n metering port-forward pod/llm-token-stats-pool-default-0 18081:8081` 后访问 /conn-quotas 和 /token-quotas。默认无规则放行。两个插件依次读取 x-sfe-api-key 和 Authorization，用户头为 x-sfe-user-id。

检查所有网关 Pod 的 envoy、observer、counter-service 日志以及 Doris events_raw 中的 gateway_instance_id 和 usage_observed。仅业务返回 200 无法证明插件已加载。默认直写批次可等待 300 秒。Envoy 的监听端口探针不检查 Redis 或 Doris，容器崩溃或 Pod 重建仍会影响 Kubernetes 就绪状态。


## 启用池级 EPP

在源码目录执行以下命令。参数只适用于独立 Envoy 包。新包默认归档六个镜像，包括 `ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.1.0`。

```sh
make package DEPLOY_MODE=envoy PACKAGE_DIR=dist/package-epp \
  PACKAGE_ARGS='--enable-epp --pool-name deepseek --model-namespace ai --model-label inference-pool=deepseek --model-port 8000 --replicas 2'
```

沿用上面的首次部署步骤。独立包始终生成 10-rbac.yaml。同命名空间的 EPP 共用其中的 ServiceAccount 和 Role `sfe-inference-epp`，RoleBinding 为 `sfe-inference-ep`，每个网关命名空间只需应用一次。跨命名空间时，40-applications.yaml 另含池专属账号和权限，目标命名空间 ai 需要预先存在。网关使用同一池内 Service 访问一个 Recreate 单副本 EPP。只有 EPP 的 ServiceAccount 需要目标命名空间的 Pod get/list/watch 权限。EPP 使用明文 gRPC 并接收推理请求正文副本，限可信网络使用。Kubernetes 1.22 使用 TCP 就绪探针，Envoy 另做 gRPC 健康检查。确认 Pod Ready 后再核对实际选址。

```sh
kubectl -n metering rollout status deployment/llm-token-stats-pool-deepseek-epp
kubectl -n metering rollout status statefulset/llm-token-stats-pool-deepseek
kubectl -n ai label pod model-0 inference-pool=deepseek llm-d.ai/context-length-range=0-2048
kubectl -n ai label pod model-1 inference-pool=deepseek llm-d.ai/context-length-range=2049-131072
```

路由范围使用 EPP 估算的输入 token 数，标签端点均包含在范围内，无范围标签的模型仍可入选。启用过滤后按上下文匹配、运行请求数、排队请求数和 KV Cache 使用率评分，权重依次为 8、4、2、1。模型需在推理端口提供 HTTP /metrics，暴露 vllm:num_requests_running、vllm:num_requests_waiting 和 vllm:kv_cache_usage_perc。最高分胜出，同分轮询。

Envoy 只为具有 Content-Length、未压缩、非空且不超过 8 MiB 的 POST 请求调度，路径包括 /v1/chat/completions、/v1/completions、/v1/embeddings、/v1/responses。其他请求直接按池内 LEAST_REQUEST 转发。网关 Lua 过滤器会缓冲符合条件的正文并向本机专用监听器发起一次选址请求，只提供方法、路径和固定的 JSON 类型，不复制客户凭据或查询参数。该监听器通过 FULL_DUPLEX_STREAMED ext_proc 调用 EPP，不连接模型。原始请求保留在网关，实际模型响应和 SSE 不经过 EPP。此方式增加内存和复制开销，8 MiB 是单次调度的正文上限，生产需按并发压测。

2 秒内未获得有效选址、EPP 主动报错、目标不在 DNS 成员中或 EPP 不可用时，使用相同池内的负载均衡。模型请求至多下发一次。实例必须可安全互相兜底，标签范围不提供硬隔离。需要硬性模型授权或上下文隔离时请分池。优先级、Flow Control 排队和依赖真实响应的调度插件未开启。

关闭时使用相同参数去掉 --enable-epp，重新打包并应用新的 40-applications.yaml。等待网关滚动完成，再从旧清单中只删除该池的 EPP Deployment、Service、ConfigMap、ServiceAccount 和模型命名空间中的 RoleBinding、Role。保留 10-rbac.yaml 的公共账号和授权，不要删除共用基础设施、模型 Service 或旧版网关 PVC。

## 配额管理脚本

包内 `scripts/counter-service-client/README.md` 说明两组测试脚本的使用方法。使用上文的端口转发后，设置 `export BASE_URL=http://127.0.0.1:18081`，并将示例脚本内的固定 Service 和端口改为实际推理池入口。示例会覆盖对应规则，仅在测试环境执行。批量导入工具位于 `scripts/import-service-configs.sh`。

Wasm 随镜像交付，摘要见 `manifest.json`。独立 SQL 位于 `00_nstruction/migrations/`，初始化 Job 使用 `20-doris-migrations.yaml` 里的单副本 SQL。
