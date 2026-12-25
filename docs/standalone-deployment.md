# 独立 Envoy 推理池部署

本文介绍离线 YAML 清单。使用 Helm 时，在每个命名空间安装一次[公共 Chart](../helm/standalone-common/README.md)，再按池安装[推理池 Chart](../helm/standalone-envoy/README.md)。Helm 管理的各池共享 Discovery 身份和连接信息，每个池独立生成 Observer 配置。

适用于 Kubernetes 1.22.17。每个池有一个入口 Service、一个成员 ConfigMap、一个 StatefulSet。每个副本在同一 Pod 内运行 Envoy、Observer、Counter Service 和 Discovery。Envoy 1.40.2 镜像内置认证、限流、采集三个 Wasm，分别通过本地文件 ECDS 加载，未加载时用 Lua 透传。原生清单默认关闭 EPP，启用后也无需 Istio 或推理 CRD，离线清单不提供 TLS 或优先级排队。仅向可信网络开放入口。

## 制作与导入

安装 Helm 3 和 Python 的 PyYAML 后，在源码目录执行 `make package`，默认生成独立 Envoy 包，输出目录 `dist/package` 必须为空。Istio 包使用 `make package DEPLOY_MODE=istio`。下面的示例自定义了输出目录和模型选择器。

```sh
make package DEPLOY_MODE=envoy PACKAGE_DIR=dist/envoy \
  PACKAGE_ARGS='--namespace metering --pool-name deepseek --model-namespace ai --model-label inference-pool=deepseek --model-port 8000 --replicas 2 --include-dependency-images'
```

认证默认关闭。原生清单在 `PACKAGE_ARGS` 中追加 `--enable-auth` 即可使用本地测试模拟器（127.0.0.1:8082）。追加 `--auth-host auth.metering.svc.cluster.local --auth-port 8080` 即可启用外部 HTTP 认证，服务端需自行提供。插件先于限流和采集调用 `POST /authorize`，超时 100 ms。上述 deepseek 池的认证请求使用 `"service": "metering/llm-token-stats-pool-deepseek"`，不传端口或 Cluster。插件加载失败、配置不可用及服务故障均放行，请通过已知应拒绝的请求验证认证生效。

从这里起在制品根目录操作。执行 `sha256sum -c SHA256SUMS`，再用 `docker load -i images/images.tar` 导入，并将镜像同步至所有目标节点或内网仓库，使用仓库时同步修改清单镜像地址。默认归档网关、认证模拟器、Observer、Counter Service、Consumer 和 usage-worker。Redis、Doris 和可选 Kafka 需按 manifest.json 的 external_images 另行提供，加上示例中的依赖开关可一并归档。

### 使用发行包中的 Helm Chart

准备好 Redis 和 Doris 后，可用以下命令替代原生推理池清单。先在命名空间安装一次公共 Chart，再安装各推理池。请用受保护的 values 文件提供 `doris.dsn` 和 Redis 配置。示例关闭 Istio 入口，启用测试认证。

```sh
helm upgrade --install llm-token-stats-common helm/standalone-common-*.tgz -n metering -f "$COMMON_VALUES"
helm upgrade --install llm-token-stats-pool-default helm/standalone-envoy-*.tgz -n metering \
  --set-string service_id=svc-001,provider_id=provider-001,provider_name=智能推理平台 \
  --set istio.enabled=false --set auth.enabled=true
```

`helm show values helm/standalone-envoy-*.tgz` 可查看已写入的镜像版本。Envoy、Discovery、Observer、Counter Service 和模拟器直接使用本次构建的镜像。Helm 推理池从 0.8.0 起常驻单副本 EPP，离线部署请使用 `--enable-epp` 归档 EPP 镜像或单独导入。策略热更新和队列开关见[推理池 Chart](../helm/standalone-envoy/README.md#选址策略)。原生清单的认证和路由开关不改写 Chart 默认开关。

模拟器仅供测试。使用 `x-sfe-api-key` 或 `Authorization: Bearer <测试 Key>`，`key-high` 和 `key-high-b` 均返回 high，`key-middle` 和 `key-low` 分别返回 middle 和 low。缺少 Key 返回 401，未知 Key 返回 403。生产环境请替换 `auth.image` 或指定外部 `auth.host`。以下步骤适用于原生清单。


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
kubectl apply -f 01_application/30-upstreams.yaml
kubectl apply -f 01_application/40-applications.yaml
kubectl apply -f 01_application/50-usage-worker.yaml
kubectl -n metering rollout status statefulset/llm-token-stats-pool-default
```

默认 Observer 本地 SQLite 落盘后直写 Doris。使用 Helm 时按[公共 Kafka 配置](../helm/standalone-common/README.md#共享-kafka-地址和-topic)设置地址和 Topic，在各池设置 `observer.config.output_mode: kafka`，跳过 50-observer.yaml。使用清单部署时，切换 Kafka 前先部署 options/kafka 的 10 至 40 清单并确认 Kafka 初始化完成、Consumer 就绪，再应用 50-observer.yaml 并重启使用该配置的所有池。不同池复用同一组 Redis、Doris 和 Observer 连接配置。新增池时使用唯一 --pool-name，依次部署新包 01_application 下的 10-rbac.yaml、30-upstreams.yaml、40-applications.yaml。推理池 StatefulSet 不申请 PVC，Observer 的 SQLite 使用每个 Pod 独立的 emptyDir，--observer-storage 仅用于 Istio 模式。容器重启保留文件，Pod 删除、重建或滚动升级会丢失尚未投递的记录。

旧版带 volumeClaimTemplates 的 StatefulSet 无法原地移除该字段。建议先部署新池并切换流量，等待旧池请求结束、积压投递完成后再下线。需要沿用原名时，在维护窗口排空后重建 StatefulSet。旧 PVC 不会被新 Pod 使用，单独确认数据后再处理。

## 成员管理与验证

独立池只用 ConfigMap 管理成员。初始文件为 `01_application/30-upstreams.yaml`。以下示例同时使用标签、Pod 名、外部 IPv4 和域名。

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: llm-token-stats-pool-default-upstreams
  namespace: metering
data:
  upstreams.yaml: |
    pods:
      - namespace: metering
        selector:
          inference-pool: default
        port: 8000
      - name: model-special-0
        port: 8100
        health_check:
          enabled: true
          type: http
          port: 8080
          path: /health
          interval: 5s
          timeout: 2s
          healthy_threshold: 2
          unhealthy_threshold: 3
    external:
      - inference.example.com:9000
      - host: 192.168.1.100
        port: 8001
        health_check:
          type: tcp
          interval: 10s
          timeout: 1s
```

修改成员后只执行 `kubectl apply -f 01_application/30-upstreams.yaml`，也可以用 `kubectl -n metering edit configmap llm-token-stats-pool-default-upstreams`。升级前保存在线成员配置，避免重新应用初始文件覆盖修改。旧模型 Headless Service 在新网关全部接管后可单独下线。旧镜像缺少 Discovery，升级需同步更换镜像和清单。

- 每个池监听一个模型命名空间，由 `--model-namespace` 指定，默认与网关相同。规则省略 namespace 时取该命名空间。每条规则使用 name 或非空 selector，端口取实际监听端口。只纳入 Ready 且未进入删除流程的 Pod。所有规则取并集，相同 IP 和端口去重。同一 Pod 命中不同端口时会产生多个端点。
- `--model-label` 和 `--model-port` 仅生成初始规则。默认标签为 inference-pool=池名，多项标签必须同时满足。请用独立的成员标签，需要在重建后保留的标签写入模型工作负载模板。
- 外部服务使用可从网关访问的 HTTP 地址，域名每 5 秒解析 IPv4，解析失败时沿用该域名上一次成功结果。要下线请从 ConfigMap 删除该条目。限制 ConfigMap 写权限，避免将业务请求及凭据发给不可信地址。不要把网关自身配置为上游。
- Discovery 监听 Pod 和指定的 ConfigMap，原子替换共享卷中的端点文件。非法配置或误删 ConfigMap 时，运行中的 Discovery 保留上一次有效规则。显式设置 `pods: []` 和 `external: []` 清空池，空池返回 503。首次启动尚无有效快照时也是空池。各副本异步收敛，停机前须确认所有副本不再分配新请求，并等待在途 SSE 结束。

### 实例健康检查

在每条 Pod 或外部服务规则内配置 `health_check`。上例中 model-special-0 的业务端口为 8100，探测端口为 8080。外部 IPv4 实例通过 TCP 检查自己的 8001 端口。未配置探针的实例仅受成员规则和 Pod Ready 约束。外部服务需要探针时使用 host 和 port 分字段写法。

| 字段 | 含义与默认值 |
| --- | --- |
| enabled | 省略整个 health_check 或设置 false 时不探测。写了 health_check 后默认开启 |
| type | 开启时必填，http 或 tcp |
| port | 默认使用业务端口，范围 1 到 65535 |
| path | HTTP 必填，以 / 开头。GET 返回 200 视为成功，不跟随重定向。TCP 只检查连接，不填 path |
| interval | 默认 5s，每个实例最多一个在途探测 |
| timeout | 默认 2s，超时计一次失败 |
| healthy_threshold | 默认连续成功 2 次后加入或恢复 |
| unhealthy_threshold | 默认连续失败 3 次后摘除 |

修改探针只需更新成员 ConfigMap。间隔、超时和阈值必须为正。相同 IP 和业务端口只探测一次，先处理 pods，再处理 external，重复匹配时取最后一条规则的探针配置。按标签匹配多个 Pod 时各自独立计数。新加入或更换探针的实例先等待健康确认，未变更的实例保持原状态。仅剩一个实例时，更换探针可能短暂返回 503。已有 SSE 流自然结束。停用探针后，符合成员规则的地址直接可用。

网关和可选 EPP 的每个 Discovery 副本独立探测并发布可用端点。探测流量随副本数量增加。升级旧版池级探针时，移除旧的 `--model-probe` 或 Helm 的 `upstream.probe`，将检查参数写入对应的规则。首次升级需要更换镜像并同步更新部署清单。


```sh
kubectl -n metering label pod model-0 inference-pool=default
kubectl -n metering logs llm-token-stats-pool-default-0 -c discovery
kubectl -n metering port-forward service/llm-token-stats-pool-default 18080:8080
```

在另一终端请求 127.0.0.1:18080，使用合法 DNS Host 和 POST /v1/chat/completions 核对模型实际命中。执行 `kubectl -n metering label pod model-0 inference-pool-` 摘除前检查其他规则是否仍匹配该实例。

Envoy 路由引用 `models`，采集插件连接 `observer`。认证、采集和限流插件的 `vm_config.configuration.value` 必须指定同一入口 Service。即使模型在其他命名空间或监听其他端口，也要使用推理池入口的命名空间和端口。

```yaml
service_name: metering/llm-token-stats-pool-default
service_port: 8080
service_id: "svc-001"
provider_id: "provider-001"
provider_name: "智能推理平台"
```

原生清单打包时可同时传入 --service-id、--provider-id、--provider-name。未设置时仅按入口服务名记录，三个附加字段为 NULL。Helm 必须通过 values 填写这三项，删除旧的 service.port。配置 service_lookup.uri 后，Token 规则使用查询返回的 service_name，服务和供应商身份均取自查询结果。

升级时配套更新网关镜像和清单，旧镜像无法识别新的服务身份配置。限流规则使用入口身份 `metering/llm-token-stats-pool-default` 和端口 8080，Token 规则只使用服务名和 Key 摘要。管理端仅监听 Pod 回环地址，可由授权管理员执行 `kubectl -n metering port-forward pod/llm-token-stats-pool-default-0 18081:8081` 后访问 /conn-quotas 和 /token-quotas。默认无规则放行。两个插件依次读取 x-sfe-api-key 和 Authorization，用户头为 x-sfe-user-id。

检查所有网关 Pod 的 envoy、observer、counter-service 日志以及 Doris events_raw 中的 gateway_instance_id 和 usage_observed。仅业务返回 200 无法证明插件已加载。默认直写批次可等待 300 秒。Envoy 的监听端口探针不检查 Redis 或 Doris，容器崩溃或 Pod 重建仍会影响 Kubernetes 就绪状态。


## 启用池级 EPP

在源码目录执行以下命令。参数只适用于独立 Envoy 包。启用 EPP 后归档七个项目及调度镜像，包括 `ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.1.0`。

```sh
make package DEPLOY_MODE=envoy PACKAGE_DIR=dist/package-epp \
  PACKAGE_ARGS='--enable-epp --pool-name deepseek --model-namespace ai --model-label inference-pool=deepseek --model-port 8000 --replicas 2'
```

沿用上面的首次部署步骤。每池的 10-rbac.yaml 授予 Discovery 对指定 ConfigMap 和模型命名空间 Pod 的 list/watch 权限。EPP Pod 中的 Discovery 读取同一份成员配置，生成 /eds/endpoints.yaml，EPP 通过 file-discovery 热加载。Envoy 通过文件 EDS 独立更新，各 Discovery 独立维护探测结果。EPP 使用明文 gRPC 并接收推理请求正文副本，限可信网络使用。Kubernetes 1.22 使用 TCP 就绪探针，Envoy 另做 gRPC 健康检查。确认 Pod Ready 后再核对实际选址。

```sh
kubectl -n metering rollout status deployment/llm-token-stats-pool-deepseek-epp
kubectl -n metering rollout status statefulset/llm-token-stats-pool-deepseek
kubectl -n ai label pod model-0 inference-pool=deepseek llm-d.ai/context-length-range=0-2048
kubectl -n ai label pod model-1 inference-pool=deepseek llm-d.ai/context-length-range=2049-131072
```

路由范围使用 EPP 估算的输入 token 数，标签端点均包含在范围内，无范围标签的模型仍可入选。启用过滤后按上下文匹配、运行请求数、排队请求数和 KV Cache 使用率评分，权重依次为 8、4、2、1。模型需在推理端口提供 HTTP /metrics，暴露 vllm:num_requests_running、vllm:num_requests_waiting 和 vllm:kv_cache_usage_perc。最高分胜出，同分轮询。

Envoy 只为具有 Content-Length、未压缩、非空且不超过 8 MiB 的 POST 请求调度，路径包括 /v1/chat/completions、/v1/completions、/v1/embeddings、/v1/responses。其他请求直接按池内 LEAST_REQUEST 转发。网关 Lua 过滤器会缓冲符合条件的正文并向本机专用监听器发起一次选址请求，只提供方法、路径和固定的 JSON 类型，不复制客户凭据或查询参数。该监听器通过 FULL_DUPLEX_STREAMED ext_proc 调用 EPP，不连接模型。原始请求保留在网关，实际模型响应和 SSE 不经过 EPP。此方式增加内存和复制开销，8 MiB 是单次调度的正文上限，生产需按并发压测。

2 秒内未获得有效选址、EPP 主动报错、目标不在 可用 EDS 成员中或 EPP 不可用时，使用相同池内的负载均衡。模型请求至多下发一次。实例必须可安全互相兜底，标签范围不提供硬隔离。需要硬性模型授权或上下文隔离时请分池。优先级、Flow Control 排队和依赖真实响应的调度插件未开启。

关闭时使用相同参数去掉 --enable-epp，重新打包并应用新的 40-applications.yaml。等待网关滚动完成，再从旧清单中只删除该池的 EPP Deployment、Service、ConfigMap。保留池的 Discovery 账号、角色和成员 ConfigMap。

## 配额管理脚本

包内 `scripts/counter-service-client/README.md` 说明两组测试脚本的使用方法。使用上文的端口转发后，设置 `export BASE_URL=http://127.0.0.1:18081`，并将示例脚本内的固定 Service 和端口改为实际推理池入口。示例会覆盖对应规则，仅在测试环境执行。批量导入工具位于 `scripts/import-service-configs.sh`。

Wasm 随镜像交付，摘要见 `manifest.json`。独立 SQL 位于 `00_nstruction/migrations/`，初始化 Job 使用 `20-doris-migrations.yaml` 里的单副本 SQL。
