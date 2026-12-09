# LLM Token Stats

LLM Token Stats 在网关旁路观察大模型请求和响应，提取模型返回的 token usage，由 Observer 先落盘，再直接或经 Kafka 和 Consumer 写入 Doris，供用量统计和分析使用。系统保留请求明细、用量状态和消费恢复记录，目前支持 Chat Completions 的 JSON 与 SSE 响应。

业务请求直接经过网关到模型服务，采集通过独立的有界通道进行，采集失败时放行业务。未知用量保留 `null/unknown`，不按零用量计算。请求和响应正文只在采集过程中临时处理，不写入 Kafka、数据库或日志。

当前协议已移除 application_id。Wasm 仅从 Authorization: Bearer 提取临时 api_key，并发送入口 authority。Observer 使用配置的 cluster_name/deployment_environment，通过服务和客户查询接口解析归属。

两个归属接口支持配置 HTTP/HTTPS POST JSON 调用及 x-remote-data 认证；URI 为空时使用未实现占位。Observer 固定 prd/stg/dev 环境，在有界异步任务中取得 ID 和名称快照；service_name、provider_name、customer_name 随事件写入 Doris 独立列及 event_json。占位或失败侧的 ID、名称和版本为 null，不回源补写历史；原始 usage 保留，业务 token 不进入事件、数据库或日志。两个接口默认各缓存成功结果 30 分钟，瞬时故障时最多再沿用 15 分钟；认证或业务明确错误清除旧值，历史快照保持不变。缓存通过各自的 `cache` 配置调整，修改后重启 Observer。具体说明见[归属接口说明](docs/spec/plan/host-service-provider-implementation.md)。


当前请求标识分为：Observer 生成的内部 `observation_id`、Wasm 从 `logical_request_id_headers` 有序列表提取的可空客户端 `logical_request_id`，以及网关可见的 `x_request_id`。候选列表缺省或为空时不采集客户端 ID；最多 8 个头，取首个非空且匹配 `[A-Za-z0-9._:-]{1,128}` 的单值，跳过缺失、非法或重复头，不截断、不补值。配置示例按 `x-client-request-id`、`request_id` 排序。客户端 ID 可重复，内部关联和计数统一使用 `observation_id`；采集插件不再注入 `X-Metering-Request-Id`。Kafka 事件保持唯一的 `schema_version=1` 契约，当前模型直接采用上述字段语义。详情见[采集标识契约](docs/gateway-request-collection-implementation.md#22-请求标识及时间)。


流式请求已增加网关首末有效生成内容时间观测，Doris 明细视图派生 TTFT/TPOT；响应 token 不估算，缺少输出量时仅保留可测 TTFT，非流式两项为 NULL。见[请求性能指标](docs/request-performance.md)。

## 架构与组件职责

```mermaid
flowchart LR
    Client[调用方] --> Gateway[Istio / Envoy 网关]
    Gateway --> Model[模型入口服务 A]
    Auth[现有鉴权服务 ext_authz] -. 访问判定 .-> Gateway
    Gateway --- Wasm[网关内 Wasm 插件]
    Gateway -. 加载时 HTTP 下载 Wasm .-> Observer
    Wasm -. 有界 gRPC 观察流 .-> Observer
    Observer --> Spool[本副本 PVC 上的 SQLite]
    Spool -->|离线包默认：Observer 直写| Doris
    Spool -->|可选：Observer 原生 Producer| Kafka
    Kafka --> Consumer
    Consumer -->|Stream Load / SQL 确认可见性| Doris
```

| 组件 | 职责 | 运行方式与实现情况 |
| --- | --- | --- |
| Istio / Envoy 网关 | 执行鉴权、路由和业务转发，向 Wasm 提供入口 Host、路由和 Bearer 凭证 | 复用现有入口网关；本地使用 `istio/proxyv2:1.13.5` 中的 Envoy |
| Gateway Observer Wasm | 按 POST 与精确路径白名单选择请求，`route_name: "*"` 忽略路由名；默认跳过请求正文，可显式开启请求体分片采集；有界旁路发送响应片段，在共享 gRPC 流中复用多个观察 | 已实现；在网关内加载和运行，不单独部署，也不直接连接 Kafka |
| Observer | 接收观察流，分配请求 ID，解析 JSON / SSE usage，生成 `request_started`、`usage_observed` 事件，提交到 SQLite 后异步直写 Doris 或发送 Kafka | 已实现；入口为 `cmd/observer/`，提供 gRPC、两类归属查询占位、健康检查、指标及独立 HTTP Wasm 下载端口 |
| Kafka | 缓冲结构化事件，按分区保存消费位置，为 Consumer 重放提供数据 | 外部基础设施；本地由 Compose 启动 |
| Consumer | 校验事件与摘要，去重并保留冲突证据；将明细、拒绝诊断、日期通知和批次凭据写入 Doris，确认全部可见后提交 offset | 已实现；入口为 `cmd/consumer/`，多个副本使用同一 consumer group 分摊分区 |
| Doris | 保存事件、请求视图、冲突标记和消费协调状态，支持 SQL 查询 | 已提供迁移；本地使用单 FE / BE，生产使用独立集群 |
| Fixture | 模拟 ext_authz 访问允许和模型 JSON / SSE 响应 | 已实现；仅用于开发和测试，不提供真实鉴权或模型调用 |
| usage-worker | T+1 日/月物化视图刷新、历史修正和自然月清理 | 每日单次执行，月视图嵌套读取日视图；生产验收待完成 |
| Auth、平台 API / 门户 | 密钥鉴权、查询与管理交互 | 尚无完整部署实现；采集接入复用已有鉴权能力 |

采集范围是模型入口服务 A，不重复统计 A 调用内部 B / C 的请求。观察 ACK 和响应中的计量 ID 都不能证明事件已写入 Kafka / Doris。判断采集是否完整，还需要核对独立网关请求指标、Consumer 水位和缺口记录。

## 编译与构建镜像

### 工具与版本

主模块使用 Go 1.25.0，插件使用 TinyGo 0.40.1 和仓库内固定的 Proxy-Wasm SDK，Python 脚本需要 3.10+。`make test` 包含 Go 竞态测试，需要可用的 C 编译器；开发联调还需要 Docker Engine 和 Docker Compose v2。以下命令均在仓库根目录执行。

Compose 直接加载联调使用 proxyv2 1.13.5；ECDS 隔离评估使用 proxyv2 1.14.6 数据平面，保留原 1.13.5 控制面。Kafka 和 Doris 分别使用 3.9.2、4.1.3。替换网关或 SDK 版本后，需要重新验证 ABI、hostcall 和过滤器行为。

```sh
make test       # 契约检查、Python 测试、主模块和独立插件模块的 Go 竞态测试
make build      # 生成 dist/observer、dist/consumer、dist/usage-worker、dist/fixture
make wasm       # 生成 dist/gateway-observer-v1.wasm，并检查 ABI
make manifest   # 生成 dist/collection-manifest.json，记录工具版本与文件摘要
```

修改 Protobuf 后使用 `make generate` 重新生成代码；protoc 及插件的固定版本见[组件运行说明](docs/collection-components.md#协议生成与版本)。

### Observer 与 Consumer 镜像

项目构建的镜像及项目创建的 Kubernetes 对象统一使用 `llm-token-stats-` 前缀，包含 usage-worker、Kafka/Doris 部署和测试辅助对象；官方依赖镜像和命名空间保留原名。现有源代码路径、二进制和 Wasm 文件名保持不变。

升级时，改名后的清单会创建新资源。先停用旧 Consumer、usage-worker 和旧采集 EnvoyFilter，再启用对应新工作负载，避免重复调度或重复过滤；Kafka/Doris 数据及 PVC 迁移需单独安排，不会自动搬迁或删除。旧 EnvoyFilter 包括固定名、按 UID 或标签摘要生成的旧名称，应按旧清单移除。

两个 Dockerfile 都从源码构建 Go 服务二进制。Observer 镜像还会复制宿主机上 `make wasm` 生成的插件，因此必须先生成 Wasm，再构建镜像。

镜像版本由 `scripts/image_tag.py` 统一生成：当前提交有 Git tag 时使用该 tag，否则使用至少 12 位 commit 短 hash，例如 `llm-token-stats-observer:v1.2.3` 或 `llm-token-stats-observer:2d36b71036b8`。同一提交有多个 tag 时，按 Git 版本排序取最高项；历史提交的 tag 不用于当前版本。Git tag 不符合 Docker tag 的字符或长度限制时，脚本直接报错。

以下以 `linux/amd64` 为例，镜像仓库请按实际发布环境设置：

```sh
export IMAGE_REGISTRY=registry.example.com/llm-token-stats
export IMAGE_TAG="$(python3 scripts/image_tag.py)"
export OBSERVER_IMAGE="$IMAGE_REGISTRY/llm-token-stats-observer:$IMAGE_TAG"
export CONSUMER_IMAGE="$IMAGE_REGISTRY/llm-token-stats-consumer:$IMAGE_TAG"

make wasm
docker build --platform linux/amd64 -f deploy/observer/Dockerfile -t "$OBSERVER_IMAGE" .
docker build --platform linux/amd64 -f deploy/consumer/Dockerfile -t "$CONSUMER_IMAGE" .
docker push "$OBSERVER_IMAGE"
docker push "$CONSUMER_IMAGE"
```

### 分发镜像与完整 Kubernetes 清单

```sh
make package # Host 默认匹配全部合法 DNS 域名
# 只采集指定域名：
make package PACKAGE_ARGS="--accepted-request-host api.company.com --accepted-request-host '*.company.com'"
# 指定目标集群、命名空间、StorageClass 和输出目录：
make package PACKAGE_DIR=dist/target-package \
  PACKAGE_ARGS='--accepted-request-host api.company.com --namespace metering --cluster-name kind --storage-class standard'
# 需要离线携带 Kafka、Doris、Istio proxyv2 镜像时显式开启：
make package PACKAGE_DIR=dist/package-with-dependencies \
  PACKAGE_ARGS='--accepted-request-host api.company.com --include-dependency-images'
```

`make package` 构建两个 Wasm 和 Observer、Consumer、usage-worker、Counter Service 四个应用镜像。可分别用 `make wasm-observer` 和 `make wasm-limiter` 构建对应插件。两个独立 Wasm 位于 `wasm/`，应用镜像共用 `images/images.tar`，默认平台为 `linux/amd64`。增加 `--include-dependency-images` 时同时归档 Redis 8.6.1、Kafka 3.9.2、Doris 4.1.3 和 Istio proxyv2 1.14.6。

默认部署使用 Doris 直写。Kafka 的 broker、Consumer 和切换配置随包放在 `options/kafka/`。应用镜像归档包含 Consumer，供离线启用 Kafka 选项。默认部署需要在目标节点准备 Doris 镜像，启用 Kafka 时再准备 Kafka 镜像。Istio 复用已有网关。`manifest.json` 记录镜像及可选清单路径。

省略 `--accepted-request-host` 时，打包默认写入 `accepted_request_hosts: ["*"]`，匹配全部合法 DNS Host。显式提供参数时完整覆盖默认值，多个域名或模式重复传参，支持精确域名、`*.company.com`（任意层级子域名，不含根域名）和 `*`；通配符需加引号，避免被 Shell 展开。脚本在构建或导出镜像前校验并规范化名单，拒绝显式空名单、非法项、重复项、超限及非 ASCII 字符。规范化后的名单写入 `envoyfilter.yaml` 的插件配置、`gateway-observer.json` 和 `manifest.json`。

镜像构建使用本仓库 Kubernetes 测试所用的 host 网络，并传入代理环境变量；需要切换网络时可指定 `--build-network default`。服务镜像版本取自当前 Git tag / commit hash，Wasm 随 Observer 镜像分发。包内还包含镜像 ID、Wasm 摘要和全包文件校验和。输出目录非空时，打包脚本会拒绝覆盖，可通过 `PACKAGE_DIR` 指定新目录。

包内 `k8s/` 提供默认部署所需的 Namespace、Doris、Observer StatefulSet、usage-worker 和各自的配置、凭据与初始化 Job。`options/kafka/` 提供 Kafka Service 和 StatefulSet、topic 初始化 Job、Consumer Deployment 及其 ConfigMap 和 Secret，并提供切换 Observer 的 ConfigMap。全部清单均已渲染。

包根目录 `migrations/` 提供按顺序执行的 `001_init.sql` 至 `004_observer_direct.sql`，以及 `upgrades/` 中的存量升级 SQL。库名按 `--database` 渲染，副本分配沿用目标库及集群策略。迁移与可选清单均纳入 `SHA256SUMS`。

启用归属查询 API 时，`service_lookup.credential_env` 只填写环境变量名 `METERING_SERVICE_LOOKUP_TOKEN`，真实密钥放入 `llm-token-stats-observer-lookups` Secret 的同名键；不要将密钥直接填进 `credential_env`。客户查询同理使用 `METERING_CUSTOMER_LOOKUP_TOKEN`，URI 为空时无需提供凭据。修改 ConfigMap / Secret 后重启 Observer。

Kafka 默认使用 24 分区、单副本，数据保留 72 小时。存储默认使用集群 StorageClass，可通过 `--storage-class` 和 `--observer-storage`、`--kafka-storage`、`--doris-fe-storage`、`--doris-be-storage` 调整。分发配置使用明文 Kafka、Doris root 空密码和 `dev` 环境标识，适用于受控开发环境。生产环境的独立基础设施和认证配置见下文。

部署复用目标集群已有的 Istio 和网关。打包不访问 Kubernetes，也不读取当前 context，不绑定 Pod 名称、UID 或副本数。通过 `--gateway-namespace` 和可重复的 `--gateway-label KEY=VALUE` 指定目标工作负载，默认 `istio-system`、`istio=ingressgateway`；显式标签替换默认选择器，多个标签同时匹配。目标网关需显式设置 `ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false` 并完成一次滚动，保留 Envoy outbound 集群的 mTLS 下载；此开关影响该网关上的所有 ECDS 远程 Wasm，部署前核对其他插件。

包根目录的 `envoyfilter.yaml` 是启用采集的清单。目标命名空间、工作负载标签和资源名记录在 `manifest.json`，需要重新渲染时可使用 `gateway-observer.json`。包内清单按工作负载标签匹配。在 Istio 根配置命名空间部署时，其他命名空间的同标签网关也可能匹配。应用前确认所有匹配的网关代理均兼容 ECDS。

包内 `README.md` 直接复制自仓库根目录。以下命令在分发包根目录执行。示例使用默认采集命名空间 `metering`，实际值见 `manifest.json` 的 `namespace`。

```sh
sha256sum -c SHA256SUMS

# 在所有可能调度相关 Pod 的节点上导入镜像，按运行时选择一条：
docker load -i images/images.tar
# sudo ctr -n k8s.io images import images/images.tar
# kind load image-archive images/images.tar --name kind

kubectl apply -f k8s/
kubectl -n metering wait --for=condition=complete \
  job/llm-token-stats-doris-init --timeout=20m
kubectl -n metering rollout status statefulset/llm-token-stats-observer --timeout=5m

# 确认网关和 Observer 就绪后启用采集：
kubectl apply -f envoyfilter.yaml
```

停用采集时在包根目录运行 `kubectl delete -f envoyfilter.yaml`，等待网关同步配置。

### 按需部署并发限流

统一包的 `options/rate-limiter/` 包含限流所需的 Redis、Counter Service 和独立 EnvoyFilter。已有采集可以先按上节部署。只有在需要并发限流时才应用以下清单。

1. 检查 `manifest.json` 中的 `rate_limiter_namespace`、`gateway_namespace` 和 `gateway_selector`。网关侧请求顺序为鉴权、采集、限流、router。核对匹配工作负载和活动监听器中的顺序。
2. 使用新 Redis 时，在限流服务命名空间创建 `rate-limiter-redis-secret`，用键 `redis-password` 提供实际密码。已有部署复用同一 Secret 和 PVC。按顺序应用 `rate-limiter-redis.yaml` 和 `rate-limiter-counter-service-deployment.yaml`。
3. 等待 Counter Service 就绪。从管理网络通过 `/config` 或包内 `import-service-configs.sh` 写入 Service 端口规则。确认 `/wasm/rate-limiter-plugin.wasm` 的 SHA-256 与 `manifest.json` 相符，再应用 `options/rate-limiter/rate-limiter-plugin-envoyfilter.yaml`。
4. 关闭了 Agent Wasm 下载转换的网关，可使用包内 `options/rate-limiter/reload_gateway_filter.py` 重推限流 ECDS。运行 `python3 options/rate-limiter/reload_gateway_filter.py --context <目标上下文> --gateway-namespace <网关命名空间> --rate-limiter`。旧源码部署需增加 `--envoyfilter-name rate-limiter`。网关需启用 `.*extension_config_discovery.*` 指标。使用真实路由验证放行及超限 429。单独停用限流可删除限流 EnvoyFilter。回滚限流时同时恢复对应版本的 Counter Service 镜像和 EnvoyFilter，保持 Redis 原卷及配置。Observer 有独立的升级和回滚入口。

已有旧发行包的集群沿用 `rate-limiter-plugin`、`rate-limiter-counter-service`、`rate-limiter-redis` 及其 Secret、PVC。打包时用 `--rate-limiter-namespace` 指定旧服务所在命名空间。若旧集群直接应用过源码模板，加 `--rate-limiter-legacy-source-names` 以沿用 `rate-limiter`、`counter-service`、`redis-deployment`、`redis-service`、`redis-secret` 和 `redis-pvc`。部署前先核对现网名称、selector、Secret 和 PVC。旧 `token-stats` 若还挂载在网关上，先移除其过滤器并确认活动监听器已更新，再升级 Wasm 下载服务。旧限流 Wasm 使用旧构建方式时只在原代理版本上验证过。跨代理版本升级时先更新 Counter Service 和限流 EnvoyFilter，在原代理上验证 429，再升级代理并启用采集。回到旧发行包前要核对旧 Wasm 与目标代理的兼容性。并发规则 API 和 Redis 格式见[限流组件文档](components/rate-limiter/README.md)。

在本地 `istio/proxyv2:1.14.6` 双插件联测中，Observer 停机后复现了 Envoy 在 gRPC 流清理期间崩溃、网关容器重启。双插件上线需要在目标数据面上通过 Observer 停机、业务继续转发、采集恢复及网关零重启验收。

隔离验收可执行 `make k8s-test-rate-limiter` 和 `make k8s-test K8S_TEST_ARGS='--context kind-kind --namespace metering-wasm-coexistence --group coexistence'`。用本地旧发行包镜像跑原地升级时，给共存专项追加 `--rate-limiter-upgrade-image <旧镜像:版本>`。结束后执行 `kubectl --context kind-kind delete namespaces metering-wasm-coexistence`。


Kafka 的启用方式由打包参数 `--observer-output-mode kafka` 改为部署可选清单。先部署 broker、topic 和 Consumer，最后应用 Observer 的切换配置并重启。若已按环境修改 Observer 参数，将相同修改同步到可选 ConfigMap 后再应用。

```sh
kubectl apply -f options/kafka/10-infrastructure.yaml \
  -f options/kafka/20-config.yaml -f options/kafka/30-init.yaml
kubectl -n metering wait --for=condition=complete job/llm-token-stats-kafka-init --timeout=20m
kubectl apply -f options/kafka/40-applications.yaml
kubectl -n metering rollout status deployment/llm-token-stats-consumer --timeout=5m
kubectl apply -f options/kafka/50-observer.yaml
kubectl -n metering rollout restart statefulset/llm-token-stats-observer
kubectl -n metering rollout status statefulset/llm-token-stats-observer --timeout=5m
```

切换配置会保留 Doris 连接，原卷上的 Doris 积压可以继续补发。切回直写时，先在当前 Observer 配置中将 `observer.output_mode` 改为 `doris` 并重启，同时保留 Kafka 连接。待各 Observer 的 Kafka 积压归零且 Consumer 消费完毕后，再恢复默认 ConfigMap 并下线 Kafka 相关组件。

目标集群需事先安装兼容的 Istio 控制面与采集网关数据面，配置好业务路由和鉴权，并准备足够的 PV / StorageClass。启用前确认所有匹配网关均使用兼容 ECDS 的代理版本。Istio 1.13.x 已复现宿主崩溃。打包过程不会自动部署到集群。打包成功、清单校验通过后，仍需完成生产 G0 至 G5 验收。

### GitHub Release 下载包

[构建检查](.github/workflows/collection.yaml)和[发布工作流](.github/workflows/release.yaml)仅在推送 `v*` tag 时触发。普通分支推送与 PR 不触发，也不配置手动启动入口。发布工作流检出该 tag，运行 `make test` 和 `make package`，校验包内摘要，压缩后上传到该 tag 的 GitHub Release。当前发布平台为 `linux/amd64`，使用 Go 1.25.0 和 TinyGo 0.40.1；无需镜像仓库或额外 PAT，发布使用工作流自带的 `GITHUB_TOKEN` 和 `contents: write` 权限。

Release 默认携带 Observer / Consumer / usage-worker 镜像和嵌入的 Wasm，提供默认 Doris 清单和 `options/kafka/` 可选清单，不携带 Kafka、Doris、Istio proxyv2 镜像。目标环境需能拉取或预先导入依赖镜像。

GitHub Runner 无需访问目标 Kubernetes 集群，也不需要 Pod 身份；业务域名参数可按需限定，省略时匹配全部合法 DNS Host。在仓库 Settings → Secrets and variables → Actions → Variables 配置以下 Repository variables：

| Variable | 格式与用途 |
| --- | --- |
| `RELEASE_ACCEPTED_REQUEST_HOSTS` | 可选，业务 Host 的 JSON 字符串数组，如 `["api.company.com", "*.company.com"]`；未配置时默认 `["*"]` |
| `RELEASE_GATEWAY_LABELS` | 可选，网关标签的 JSON 字符串数组，如 `["app=ai-gateway"]`；默认 `["istio=ingressgateway"]` |
| `RELEASE_NAMESPACE` | 可选，采集命名空间，默认 `metering` |
| `RELEASE_GATEWAY_NAMESPACE` | 可选，网关命名空间，默认 `istio-system` |
| `RELEASE_ENVOYFILTER_NAME` | 可选，默认 `llm-token-stats-envoyfilter-wasm`；同一命名空间多网关独立配置时须使用不同名称 |
| `RELEASE_STORAGE_CLASS` | 可选，StorageClass 名称；未配置时使用目标集群默认值 |

网关扩容或 Pod 重建不需要修改发布参数；命名空间和标签需与目标部署约定一致。

将工作流和脚本提交到 GitHub 后，基于包含这些文件的提交创建并推送 tag：

```sh
git tag v0.1.0
git push origin v0.1.0
```

待发布 tag 必须包含发布工作流和脚本。发布参数从上述 Repository variables 读取，未设置的可选参数使用表中默认值；域名、工作负载标签和命名空间都按现有打包契约校验。

成功后，在仓库 Releases 对应版本的 Assets 下载 `llm-token-stats-<tag>-linux-amd64.tgz`、`SHA256SUMS`、`manifest.json` 和 `DOWNLOAD.md`。解压后，服务清单位于 `package/k8s/`。GitHub Release 单个附件必须小于 2 GiB；压缩包超过 1900 MiB 时，工作流上传 `.tgz.part000`、`.tgz.part001` 等分卷。下载全部附件到同一空目录，按该 Release 的说明校验、合并和解压，再执行包内 `package/README.md` 中的部署命令。[附件大小限制](https://docs.github.com/en/repositories/releasing-projects-on-github/about-releases#storage-and-bandwidth-quotas)

工作流先创建草稿并上传全部附件，上传成功才发布；含短横线的 tag（如 `v0.1.0-rc.1`）标记为预发布。已有 Release 时拒绝覆盖。上传失败可能留下草稿，删除该草稿后可以重跑；已发布版本的变更使用新 tag。构建失败时查看 Actions 日志，发布成功不代表生产部署验收完成。

采集插件默认不读取请求正文；可选请求体分片采集由 `request_body_capture_enabled` 控制，始终不改写正文，开启后由 Observer 将合法 model 保存到请求事件的 `request_model`，关闭或未知为 null。模型服务应保证流式响应返回 usage；上游缺失时保持 null/unknown。Wasm 每 Worker 默认使用 4 条共享传输流，Pod 级默认限制为 131072 个观察、256 MiB 待发及未确认载荷、524288 条记录。关闭请求体采集时，输入 1M token 不引入正文采集副本；2048 MiB 额外 RSS 上限仍须完成带/不带插件的对照验收。回归使用 `make collection-regression`，容量使用 `make capacity-test`，见[测试说明](docs/collection-capacity-test.md)。详见[响应采集与资源边界](docs/gateway-request-collection-implementation.md)和[本轮验证结果](docs/spec/plan/gateway-response-collection-verification.md)。

### Wasm 打包、下载与摘要

Observer 镜像将同一份 `dist/gateway-observer-v1.wasm` 放在 `/usr/share/metering/wasm/gateway-observer-v1.wasm`。根目录 `.dockerignore` 只放行这份 Wasm，不将其他构建产物送入镜像。网关复用已有 Istio 镜像，通过 Observer 下载插件；插件随 Observer 镜像发布，无需独立 Deployment。

生产配置可启用以下下载服务；省略 `wasm_download` 时保留原有行为：

```json
"wasm_download": {
  "listen": ":9093",
  "file": "/usr/share/metering/wasm/gateway-observer-v1.wasm"
}
```

Observer 每个副本独占 RWO PVC（默认 20Gi），使用 SQLite 保存已刷盘的事件。直写模式在 Doris 批次完成凭据可见后回收，Kafka 模式在 Kafka 确认后按记录回收；刷盘前故障仍可能漏采。通过 `metering_spool_pending_events`、`metering_spool_pending_bytes`、`metering_spool_oldest_age_ms` 观察积压，通过 `metering_producer_dropped_total`、对应目标的 `metering_spool_doris_retry_total` 或 `metering_spool_kafka_retry_total` 和 `metering_spool_reclaimed_total` 区分入口损失、投递重试和回收。

从旧 Deployment 升级时先创建 headless Service 和 StatefulSet，保留旧业务 Service 的选择器。等待新 Pod Ready，通过其独立地址发送采集并确认刷盘、回收，再将原业务 Service 选择器切换到 `app=llm-token-stats-observer-spool`。同步更新按 Pod 标签匹配的网格和网络策略。等旧 Pod 的活动观察和在途记录清零再下线旧 Deployment。缩容前先让目标序号停止接收新连接、排空活跃流和磁盘积压，再减少副本数并保留 PVC。删除 PVC 会删除其中的待发事件。

下载接口为 `GET/HEAD /wasm/gateway-observer-v1.wasm`，仅提供这一文件，默认集群地址为 `http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm`。下载服务不调用 Kafka，最多允许 8 个并发下载，超限返回 503；读头超时为 3 秒，写超时为 30 秒。启用下载服务后，文件不可读、Wasm 文件头非法或端口绑定失败都会阻止 Observer 启动。

启动本地栈后，下载并核对实际内容；生产可先在另一个终端执行 `kubectl -n metering port-forward service/llm-token-stats-observer 19093:9093`，再使用相同命令：

```sh
curl --noproxy '*' --fail --output dist/gateway-observer.download.wasm \
  http://127.0.0.1:19093/wasm/gateway-observer-v1.wasm
sha256sum dist/gateway-observer-v1.wasm dist/gateway-observer.download.wasm
```

两份摘要必须相同。渲染器读取打包时使用的同一份 Wasm，计算 `code.remote.sha256`，并配置 HTTP 下载集群和 5 秒下载超时，不额外重试。

Wasm 使用固定版本 Envoy 的 ECDS 原生远程加载；目标网关关闭 Agent 下载转换后使用现有 outbound 集群。首次下载时监听器直接使用 Lua 默认配置透传，缓存缺失 NACK 后需显式重推激活插件；逐请求转发不触发下载。

推送完成后记录两个服务镜像的仓库 digest，部署时使用完整的 `仓库地址@sha256:摘要`：

```sh
docker image inspect --format '{{json .RepoDigests}}' "$OBSERVER_IMAGE"
docker image inspect --format '{{json .RepoDigests}}' "$CONSUMER_IMAGE"
```

Kafka、Doris 使用基础设施镜像；Fixture 由本地 Compose 挂载编译产物运行，无需发布生产镜像。

## 开发环境一键启动与测试

开发时执行完整单元与契约测试，再按改动选择相关 E2E。工具安装完成，且本地 kind 集群已安装 Kubernetes 1.22.17、Istio 1.13.5 后，例如：

```sh
make test
python3 scripts/k8s_collection.py test --list-tests
make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestCollectionEndToEnd'
```

`make k8s-test` 完成编译和 Wasm ABI 验证，在隔离命名空间内执行所选真实链路及故障场景。`--test` 可重复指定 Go 顶层用例，运行其全部子用例；`--group deployment`、`--group ecds` 分别选择部署与扩容、ECDS 故障恢复专项，`--group integration` 选择全部 Go 集成用例，组和用例可组合。只选择 Go 用例时不运行部署、扩容和 ECDS 专项。不传筛选参数仍运行全量 E2E，日常开发无需每次全量执行。E2E 统一使用该入口，已移除 `make local-test`。详细依赖和断言见[测试说明](docs/kubernetes-collection-test.md)。

以下 Compose 命令仅用于手工联调，E2E 不依赖这些服务。

`make local-up` 等待基础设施就绪后，应用 `001/002/003` Doris 迁移，在独立的 metering_development 库初始化新表，并创建 24 分区、保留 72 小时的 llm-metering-development topic。它不会编译代码，但会重新渲染下载摘要，重启使用挂载产物的 Fixture、Observer、Consumer，校验下载文件后重建网关。网关只挂载生成的配置，不挂载 Wasm。配置与编排见 [deploy/local/](deploy/local/compose.yaml)。

`make summary-test` 在独立 Doris 库验证 T+1 日/月嵌套物化视图。每日任务运行前需设置真实 `collection_start_date`；运行与回填命令见[调度与恢复](docs/doris-summary-coordination.md)。离线包另包含 `k8s/50-usage-worker.yaml`，默认每天北京时间 01:00（UTC 控制面 cron 为 `0 17 * * *`）执行，目标控制面调度时区须为 UTC。

`make test` 检查代码和契约，不启动容器，也不写 Doris。`make k8s-test` 验证实际 Envoy → Observer → Kafka → Consumer → Doris 链路，覆盖 JSON / SSE、未知用量、重放去重、冲突、未知 schema 暂停、写入确认丢失和超时边界。测试使用合成数据，并保留诊断记录。

本地发布端口绑定 `0.0.0.0`，用于受控开发网络：

| 组件 | 宿主机端口 |
| --- | --- |
| 网关 / Envoy admin | `18080` / `19000` |
| Observer gRPC / 健康与指标 / Wasm 下载 | `19090` / `19091` / `19093` |
| Consumer 健康与指标 | `19092` |
| Kafka 外部客户端 | `29092` |
| Doris SQL / FE HTTP / BE HTTP | `19030` / `18030` / `18040` |
| Fixture 模型 HTTP / 模拟 ext_authz gRPC | `18081` / `19002` |

Kafka 默认公布自动识别的服务器 IPv4；多网卡或 NAT 环境在启动时指定客户端可达地址：

```sh
KAFKA_EXTERNAL_HOST=192.168.227.128 make local-up
```

手动发送合成请求、检查服务并查询入库结果：

```sh
curl -N -H 'Host: model.example.invalid' -H 'Authorization: Bearer synthetic-test-key' -H 'Content-Type: application/json' \
  --data '{"model":"fixture","stream":true,"messages":[{"role":"user","content":"synthetic fixture"}]}' \
  http://127.0.0.1:18080/v1/chat/completions
curl --fail http://127.0.0.1:19091/readyz
curl --fail http://127.0.0.1:19092/readyz
curl --fail http://127.0.0.1:19091/metrics
curl --fail http://127.0.0.1:19092/metrics

# Consumer 默认最多等待 15 秒攒批，查询时允许相应写入延迟。
docker compose -f deploy/local/compose.yaml exec -T doris \
  mysql -uroot -h127.0.0.1 -P9030 -e \
  'SELECT event_type, usage_status, input_tokens, output_tokens FROM metering_development.events_raw ORDER BY ingested_at DESC LIMIT 10;'
```

DBeaver 使用 MySQL 驱动连接 `服务器IP:19030`，数据库 `metering_development`、用户 `root`、密码为空。明文 Kafka、空密码和单副本只适用于此隔离联调环境。

```sh
# 查看状态和日志
docker compose -f deploy/local/compose.yaml ps
docker compose -f deploy/local/compose.yaml logs --tail=100 observer consumer gateway

# 修改代码后重新构建；local-up 重算下载摘要并重启相关进程
make build wasm local-up
make test
# 按当前改动选择相关 E2E，此处以普通 JSON / SSE 采集为例
make k8s-test K8S_TEST_ARGS='--context kind-kind --test TestCollectionEndToEnd'

# 停止全部联调组件，保留数据
python3 scripts/local_collection.py stop
```

Kafka、Doris 数据保存在命名卷中；不要用 `down -v` 清理需要保留的数据。启动脚本会在迁移旧容器数据时先备份到 `.tmp/local-storage-*`。服务配置修改后需要重启进程；本地配置位置、迁移行为和恢复边界见[组件运行说明](docs/collection-components.md)。

## Kubernetes 生产部署

按以下顺序部署：网关与鉴权 → Kafka / Doris → 数据库迁移 → 配置与 Secret → Consumer → Observer → 网关 Wasm 灰度启用。下面的命令用于在实际集群中渲染和发布采集组件，执行前需将地址、账号、镜像及容量替换为实际环境的值。

### 1. 准备网关与基础设施

| 组件 | Kubernetes 部署要求 |
| --- | --- |
| Istio / Envoy | 使用已验证的网关版本，准备独立灰度网关 Deployment；确保 `istio: ingressgateway` 标签与过滤器选择器一致。初始网关使用 2 Worker，实际并发数与热更新资源需验收 |
| ext_authz / Auth | 通过现有网关鉴权配置接入，独立负责业务访问判定；在 Wasm 读取前保留原 Authorization，采集不使用其身份元数据；Fixture 不用于生产 |
| Kafka | 使用平台维护的有持久卷、多 Broker 的集群或托管服务；配置 TLS / SASL、ACL 和监控。仓库未提供生产 Kafka 集群安装清单 |
| Doris | 使用 Doris Operator 或独立 FE / BE 集群，配置持久卷、备份、副本、动态分区与独立账号；[doris.yaml](deploy/doris/doris.yaml) 是单节点开发样例 |
| 网络与身份 | 网关访问 Observer gRPC（9090）和 Wasm HTTP 下载（9093）；Observer 仅生产指定 topic；Consumer 消费指定 topic/group，并访问 Doris SQL 和 Stream Load。通过 NetworkPolicy 与网格授权限制来源，放通必要 DNS 与基础设施流量 |

本文服务模板使用 `metering` 命名空间，网关过滤器使用 `istio-system`。如果环境使用其他名称，需要同步修改模板、服务 DNS、Wasm 的 `observer_cluster`，以及渲染参数 `--wasm-url`、`--wasm-cluster`。

请按现有 Istio 安装方式为 `metering` 配置 sidecar 注入和 mTLS。Observer 自身的 gRPC 和下载 HTTP 监听不提供 TLS，网关到 Observer 的认证与加密由网格承担；这些网格和网络策略需要另行配置，模板不会自动创建。

### 2. 初始化 Kafka 与 Doris

在具有管理权限的 Kafka 客户端环境创建 topic。`KAFKA_BOOTSTRAP` 是真实集群地址，`--command-config` 指向安全挂载的客户端认证配置：

```sh
kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" \
  --command-config /run/secrets/kafka/admin.properties \
  --create --if-not-exists --topic llm-metering-events \
  --partitions 24 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=259200000 --config cleanup.policy=delete

kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" \
  --command-config /run/secrets/kafka/admin.properties \
  --describe --topic llm-metering-events
```

上述副本配置需要至少 3 个可用 Broker；24 分区是容量验收初值。同一采集部署周期不在线调整分区数。为 Observer 配置 topic 生产权限，为 Consumer 配置 topic 消费和 group 权限；现有 topic 的参数要另行核对，`--if-not-exists` 不会更新已有配置。

Doris 新库按 `001 → 002 → 003` 的顺序执行迁移。表和物化视图的副本分配采用目标库及集群策略，执行前核对实际 BE 数量、标签和存储资源。SQL 保留各表原有的固定分桶数，动态分区沿用表的分桶设置。

```sh
# 在能够连接 FE SQL 的管理环境执行；认证配置由 Secret 安全提供。
for migration in 001_init.sql 002_consumer_coordination.sql 003_usage_summaries.sql; do
  mysql --defaults-extra-file=/run/secrets/doris/admin.cnf --default-character-set=utf8mb4 \
    --init-command="SET time_zone = 'Asia/Shanghai'" < "migrations/doris/metering/$migration" || exit 1
done
mysql --defaults-extra-file=/run/secrets/doris/admin.cnf \
  -e 'SHOW BACKENDS; SHOW TABLES FROM metering; USE metering; SHOW DYNAMIC PARTITION TABLES;'
```

直接执行上述命令会初始化 metering 库。如需使用其他库，先通过 `python3 scripts/render_doris_sql.py --database 库名 SQL文件` 渲染全部迁移，并同步修改 doris.database 与 DSN 中的数据库名。标识符必须以字母开头，只能包含字母、数字和下划线，最多 64 字符。确认所有迁移成功后，再部署 Consumer。

三个脚本直接定义最终模型，不提供历史补丁或旧开发库兼容迁移；已有旧结构需选择隔离空库重新初始化，工具不会自动删库。`CREATE TABLE IF NOT EXISTS` 不会转换已有表。所有 FE 都应持久化 `dynamic_partition_enable=true`，并确认 BE 为 Alive、当天及所需历史日期的分区已存在。副本、分桶等生产参数需逐项审查；仅修改副本数不足以完成容量验收。

明细按北京时间请求日期分区，保留前 12 个完整自然月加当月。003 创建手动刷新的日/月嵌套物化视图；每天由 usage-worker 生成昨日统计并修正有通知的历史日期。执行迁移只建对象，实际刷新由 CronJob 或单次任务触发。

### 3. 准备服务配置与 Secret

```sh
kubectl create namespace metering --dry-run=client -o yaml | kubectl apply -f -
cp configs/observer.production.example.json "$DEPLOY_DIR/observer.json"
cp configs/consumer.production.example.json "$DEPLOY_DIR/consumer.json"
cp configs/gateway-observer.example.json "$DEPLOY_DIR/gateway-observer.json"
```

修改这三份配置，并保持采集配置版本一致：

| 配置 | 必须确认的内容 |
| --- | --- |
| Observer | Kafka Broker、CA 和认证环境变量名；`accepted_config_versions`、`accepted_adapter_ids`；固定 `cluster_name`、`deployment_environment`（prd/stg/dev）及两个查询 URI；资源预算；`wasm_download` 的镜像内路径与下载端口 |
| Consumer | 同一 Kafka topic、稳定的 `group_id`、历史配置版本登记；Doris Stream Load 入口 `fe_url`；攒批大小与时间 |
| Wasm | `accepted_request_hosts`；规则 `route_name`（当前为 `*`，忽略路由名）、方法、精确路径、`adapter_id`、`config_version`、Observer cluster；保持默认关闭，通过渲染器显式启用 |

`fe_url` 指定首次 Stream Load 请求的入口，生产环境可填写固定 ELB 地址。Consumer 信任每一跳返回的 `Location`，允许通过 307/308 跨主机、跨端口跳转，并向目标发送 `DORIS_DSN` 中的用户名、密码和完整批次数据。所有目标都须能从 Consumer 所在网络访问。跳转最多三次，必须保留 PUT，仅接受带主机名且无内嵌凭据的 HTTP(S) 地址，每一跳均禁止 HTTPS 降级到 HTTP。升级配置时删除 `allowed_load_hosts`，严格配置解析会拒绝此旧字段。

首次使用新 consumer group 时，系统会登记 Kafka earliest。接管缺少起点记录的旧组时，需要明确指定 `initial_offsets`；不要随意更换 group 或跳到 latest。

由 Secret 管理系统在本地受保护目录准备以下文件，不把凭据填入 JSON 或提交仓库：

| 文件示例 | 内容 |
| --- | --- |
| `.private/secrets/kafka-ca.crt` | Kafka CA 证书 |
| `.private/secrets/observer-kafka-username`、`observer-kafka-password` | Observer 的 SASL PLAIN 账号与密码，无额外换行 |
| `.private/secrets/consumer.env` | Consumer 的 Kafka 与 Doris 凭据，键名见下例；文件权限设为 `0600` |

`consumer.env` 格式如下，所有占位值需由真实凭据替换：

```dotenv
KAFKA_USERNAME=替换为Consumer账号
KAFKA_PASSWORD=替换为Consumer密码
DORIS_DSN=用户名:密码@tcp(doris-fe.doris.svc.cluster.local:9030)/metering?timeout=10s&readTimeout=30s&writeTimeout=10s&interpolateParams=true&time_zone=%27Asia%2FShanghai%27
```

Doris 的 SQL 查询与 HTTP Stream Load 统一使用 DSN 中的用户名和密码，不再读取 `DORIS_USER`、`DORIS_PASSWORD`。使用独立账号，授予采集表所需的查询与写入权限。生产 DSN 应显式包含连接和读写超时。usage-worker 逐项采用 DSN 中的 `timeout`、`readTimeout`、`writeTimeout`，缺省项分别使用 5 秒、30 秒、30 秒；显式 `0s` 按 MySQL 驱动语义关闭对应超时。服务固定将 SQL 会话及 Go Location 设为 Asia/Shanghai，覆盖 DSN 中其他时区设置，示例 DSN 也使用相同设置；密码遵循 MySQL 驱动的 DSN 语法，不额外进行 URL 编码，开发环境仍支持空密码。迁移需单独执行，服务不会代为运行。Kafka 如需客户端证书，在配置中增加 `cert_file`、`key_file`，并将对应文件加入下述 TLS Secret。

升级时从 Doris JSON 对象删除 `username_env`、`password_env`，否则严格配置校验会拒绝启动；Kafka 的同名字段继续保留。配套更新 ConfigMap、Secret 和 Consumer 镜像，并重建 Pod 加载 DSN；凭据在进程初始化时读取，运行期间不热更新。回滚时配套恢复旧镜像与旧配置。

```sh
export SECRET_DIR="$PWD/.private/secrets"

kubectl -n metering create secret generic llm-token-stats-kafka-tls \
  --from-file=ca.crt="$SECRET_DIR/kafka-ca.crt" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n metering create secret generic llm-token-stats-kafka-sasl \
  --from-file=username="$SECRET_DIR/observer-kafka-username" \
  --from-file=password="$SECRET_DIR/observer-kafka-password" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n metering create secret generic llm-token-stats-consumer-credentials \
  --from-env-file="$SECRET_DIR/consumer.env" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n metering create configmap llm-token-stats-observer \
  --from-file=observer.json="$DEPLOY_DIR/observer.json" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n metering create configmap llm-token-stats-consumer \
  --from-file=consumer.json="$DEPLOY_DIR/consumer.json" \
  --dry-run=client -o yaml | kubectl apply -f -
```

### 4. 部署 Consumer 与 Observer

使用构建时记录的真实 digest 替换以下示例值。部署模板已配置探针、资源预算和只读配置 / 证书挂载；私有仓库需要在集群配置 `imagePullSecrets`。

```sh
export OBSERVER_IMAGE_DIGEST='registry.example.com/llm-token-stats/observer@sha256:替换为实际摘要'
export CONSUMER_IMAGE_DIGEST='registry.example.com/llm-token-stats/consumer@sha256:替换为实际摘要'

python3 - <<'PY'
import os
import re
from pathlib import Path

target = Path(os.environ['DEPLOY_DIR'])
for component in ('observer', 'consumer'):
    image = os.environ[f'{component.upper()}_IMAGE_DIGEST']
    if not re.fullmatch(r'[^\s]+@sha256:[0-9a-f]{64}', image):
        raise SystemExit(f'{component}: 请填写真实镜像 digest')
    manifest = Path(f'deploy/{component}/{component}.yaml').read_text()
    manifest = manifest.replace(f'REPLACE_{component.upper()}_IMAGE_DIGEST', image)
    (target / f'{component}.yaml').write_text(manifest)
PY

kubectl apply -f "$DEPLOY_DIR/consumer.yaml"
kubectl -n metering rollout status deployment/llm-token-stats-consumer --timeout=5m
kubectl apply -f "$DEPLOY_DIR/observer.yaml"
kubectl -n metering rollout status statefulset/llm-token-stats-observer --timeout=5m
kubectl -n metering get pods,svc
```

模板默认部署 2 个 Observer 副本和 1 个 Consumer 副本。扩容 Consumer 时保持同一 group，实际并行度受 topic 分区数限制；扩容 Observer 时，还需检查 HTTP/2 长连接的负载分布。

配置或 Secret 更新后，使用 `kubectl rollout restart deployment/对应名称 -n metering` 重启服务。升级配置版本时，先让 Observer 同时接受新旧版本，再更新网关；Consumer 需保留在线数据窗口内的历史注册信息。

### 5. 核对下载服务并按工作负载渲染 Wasm 配置

确认所有 Observer 副本都已使用目标镜像，且下载内容与发布产物的摘要一致后，再通过现有 Istio 发布配置准备独立灰度网关。保留已有网关的镜像、服务、端口、路由、鉴权与网格设置。以下假设灰度网关的 Deployment 名为 `istio-ingressgateway-canary`，请按实际名称替换：

```sh
export GATEWAY_DEPLOYMENT=istio-ingressgateway-canary
kubectl -n istio-system rollout status deployment/"$GATEWAY_DEPLOYMENT" --timeout=5m
kubectl -n istio-system get pods -l istio=ingressgateway -o wide

# 从上述 Deployment 选取一个实际 Pod，替换名称。
export GATEWAY_POD=替换为灰度网关Pod名

python3 scripts/render_gateway_filter.py \
  --config "$DEPLOY_DIR/gateway-observer.json" \
  --wasm-file dist/gateway-observer-v1.wasm \
  --wasm-url http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm \
  --wasm-cluster 'outbound|9093||llm-token-stats-observer.metering.svc.cluster.local' \
  --gateway-label app=istio-ingressgateway-canary \
  --envoyfilter-name llm-token-stats-envoyfilter-wasm-canary \
  --gateway-namespace istio-system \
  --output "$DEPLOY_DIR/envoyfilter.disabled.yaml"
kubectl apply -f "$DEPLOY_DIR/envoyfilter.disabled.yaml"
```

渲染器验证配置和 Wasm 产物，计算文件 SHA-256，默认使用固定名称 `llm-token-stats-envoyfilter-wasm`，不自动追加摘要。渲染和打包均可通过 `--envoyfilter-name` 指定名称；同一命名空间多网关需要独立配置时，须显式使用不同名称，例如 `llm-token-stats-envoyfilter-wasm-canary`。名称必须以 `llm-token-stats-` 开头并符合不超过 63 字符的 DNS 标签规则。启用态、关闭态与版本更新使用同一名称，修改选择器会更新同名对象。过滤器保留代理 `metadata.NAMESPACE` 匹配，即使资源位于 Istio 根配置命名空间，也只作用于目标命名空间；上例的 `app=istio-ingressgateway-canary` 必须替换为已有灰度工作负载的实际启动标签。

`gateway_instance_id` 由 Wasm 在插件启动时读取 Envoy 的 `node.metadata.NAMESPACE` 和 `node.metadata.NAME`，组合为 `namespace/pod-name`；配置 JSON 不再接受此字段。Istio 1.13.5 默认提供这两项元数据，身份读取无需额外修改网关 Pod 模板；ECDS 下载转换开关仍须按部署要求设置。多个副本共享同一 EnvoyFilter，各自读取实例名称，扩容或重建后无需重新渲染。标识不包含 Pod UID，同名 Pod 重建后标识不变；跨集群分析需结合 `cluster_name`。身份缺失、非法或组合后超过现有协议的 128 字节上限时停止该插件采集，增加 `metering_gateway_identity_unavailable_total`，业务继续放行；不截断名称、不回退到固定值，也不读取客户端请求头。

从源码部署时，先渲染 [EnvoyFilter 模板](deploy/gateway/envoyfilter.yaml) 再发布。使用离线包时，可在目标网关和 Observer 就绪后应用已渲染的 `envoyfilter.yaml`。

当前仅采集 `POST /v1/chat/completions`，不限制 VirtualService、HTTP 路由名或域名。入口使用以下规则，`route_name: "*"` 接受任意路由名及路由名不可读的情况，无需配置路由 metadata：

```json
{
  "routes": [{"route_name": "*", "enabled": true, "methods": ["POST"], "paths": ["/v1/chat/completions"], "adapter_id": "chat_completions_v1"}]
}
```

方法必须为 `POST`，路径去掉查询串后精确匹配，不做额外 URL 解码或大小写转换。其他方法和路径（包括尾斜杠、子路径）均会被忽略，不读取正文、不建立观察流，也不发送事件。`*` 只能作为完整的 `route_name` 值，不表示路径或其他字段也支持通配。采集时，全局和规则开关都必须开启。

配置中的 `route_name: "*"` 只用于筛选请求。事件的 `route_name` 记录请求头阶段可读的真实 Envoy HTTP 路由名；路由名缺失、超过 128 UTF-8 字节或无效时，记录为 `unknown`，不使用通配值或计量 metadata 替代。该字段仅用于诊断和审计，不作为客户归属、服务接纳、身份一致性或价格依据，也不代表 VirtualService 名称或实际后端。

`adapter_id` 取自命中规则；service_id/provider_id 及名称由 Observer 服务接口解析；配置 HTTP/HTTPS URI 和凭据后可返回已知归属，空 URI 为未知占位。配置仍支持精确路由名筛选，并按配置顺序选择第一个命中路由名的规则。

采集范围统一由 Wasm 顶层 `accepted_request_hosts` 决定，支持精确域名、`*.example.com` 和 `*`。后缀通配匹配任意层级子域名，不含根域名；`*` 仅匹配合法 DNS Host。请求 `:authority` 先拒绝非 ASCII 字符，再转小写并去端口和末尾点，不使用转发头。缺失、非法或不匹配的 Host 直接透传，不读取凭据、不建立观察流、不缓存或改写正文；名单缺省或为空时全部不采集。Observer / Consumer 不维护服务或 Host 白名单；旧 `accepted_service_ids`、`accepted_routes` 等字段会被严格配置解析拒绝，配置版本、适配器和事件状态一致性仍会校验。未映射事件仍可保留质量诊断。

功能尚未上线，协议、代码、配置和新开发库统一使用当前格式，不接纳旧格式消息，也不双写旧表。001 定义明细及诊断视图，002 定义消费协调与恢复事实，003 定义日/月物化视图及刷新状态。旧结构库无法通过 CREATE IF NOT EXISTS 直接升级，使用隔离空库和独立 topic/group 重新初始化。

Bearer 仅临时用于归属查询。空 URI 占位或客户查询失败时归属未知；即使用量为 known，身份也为 invalid、usage_eligible=false。启用 HTTP/HTTPS 查询并成功解析后按冻结的客户归属和名称生成事件。使用以下命令检查实际代理配置：

```sh
istioctl proxy-config all "$GATEWAY_POD" -n istio-system -o json \
  > "$DEPLOY_DIR/gateway-config-dump.json"
```

确认过滤器顺序为 ext_authz → Wasm → router，且远程 Wasm 已加载成功。检查 HTTP 下载集群 `outbound|9093||llm-token-stats-observer.metering.svc.cluster.local` 和 HTTP/2 采集集群 `outbound|9090||llm-token-stats-observer.metering.svc.cluster.local` 是否均存在，并确认网格 mTLS、网络策略和授权允许访问相应端口。集群名称以实际服务发现结果为准；仅凭 Service 已创建或健康探针成功，无法确认下载和采集链路已就绪。

使用 Istio `outbound|端口||服务DNS` 集群时，插件自动将 gRPC authority 设置为 `服务DNS:端口`，保留路由集群与 mTLS/SNI。自定义 ext_authz 配置也应显式设置 `grpc_service.envoy_grpc.authority` 为有效服务 DNS，不能让带 `|` 的集群名作为 HTTP/2 authority。

### 6. 启用、验证与回退

完成[验收清单](docs/gateway-collection-design-closure.md)中 G0 / G1 的环境、鉴权与协议验证后，从源码仓库运行以下命令启用采集：

```sh
python3 scripts/render_gateway_filter.py \
  --config "$DEPLOY_DIR/gateway-observer.json" \
  --wasm-file dist/gateway-observer-v1.wasm \
  --wasm-url http://llm-token-stats-observer.metering.svc.cluster.local:9093/wasm/gateway-observer-v1.wasm \
  --wasm-cluster 'outbound|9093||llm-token-stats-observer.metering.svc.cluster.local' \
  --gateway-label app=istio-ingressgateway-canary \
  --envoyfilter-name llm-token-stats-envoyfilter-wasm-canary \
  --gateway-namespace istio-system \
  --enable \
  --output "$DEPLOY_DIR/envoyfilter.enabled.yaml"
kubectl apply -f "$DEPLOY_DIR/envoyfilter.enabled.yaml"
```

上述源码渲染命令通过代理版本条件排除已复现崩溃的 Istio 1.13.x。候选验收数据平面为 `istio/proxyv2:1.14.6` / Envoy 1.22.7-dev。该历史版本仅用于隔离评估，生产需选择受支持的完整版本组合完成验收。[ECDS 验证记录](docs/spec/plan/envoyfilter-ecds-verification.md)

目标网关需在 Pod 注解中保留 ECDS 指标，合并到既有 `proxy.istio.io/config`，不要覆盖其他代理设置：

```yaml
proxy.istio.io/config: |
  proxyStatsMatcher:
    inclusionRegexps:
      - ".*extension_config_discovery.*"
```

目标网关首次迁移时，先仅调整相应 Deployment 并等待滚动完成（替换 CONTEXT 和目标 Deployment 名称）：

```sh
kubectl --context CONTEXT -n istio-system set env deployment/目标网关 \
  ISTIO_AGENT_ENABLE_WASM_REMOTE_LOAD_CONVERSION=false
kubectl --context CONTEXT -n istio-system rollout status deployment/目标网关
python3 scripts/reload_gateway_filter.py --context CONTEXT \
  --gateway-namespace istio-system \
  --envoyfilter-name llm-token-stats-envoyfilter-wasm-canary
```

启用清单使用 ECDS、`nack_on_code_cache_miss: true` 和 Lua 透传默认配置，监听器不等待下载。首次缓存缺失先 NACK 并后台下载；旧版 Istiod 不会因此自动重推。命令最多等待 120 秒、每 15 秒重推一次，覆盖下载失败后的 10 秒负缓存；不会重启网关。命令只原子更新指定过滤器的扩展名称和订阅名称，不改 Wasm 参数或 VM 初始化配置，并用 resourceVersion 防止覆盖并发修改。ECDS 内部名称与配置/重推 revision 隔离；Kubernetes EnvoyFilter 名称保持固定，以规避旧 Envoy 复用已失效监听器上下文的问题。超时或配置错误返回非零，保留旧有效配置或透传状态。更新被拒绝时不会自动将已激活的旧 Wasm 切换为 Lua。

EnvoyFilter 全部使用块式 YAML，插件参数位于 `google.protobuf.Struct.value` 内，也是 YAML。渲染器的独立 `--config` 输入仍使用 JSON；新 Wasm 支持严格 JSON 和有界 Protobuf Struct，保持 `schema_version=1`。YAML 语法由清单解析与准入检查；VM 内不运行依赖 panic/recover 的 YAML 解析器。Struct 解码无反射、有深度和节点界限，拒绝重复键、非法 UTF-8、非整数/非有限数及错误字段类型，保留 64 KiB 配置上限。先更新 Observer 中的新 Wasm 和匹配摘要，再发布 YAML 参数清单。构建使用 TinyGo `-buildmode=wasi-legacy`，保留 Proxy-Wasm 回调生命周期，禁止命令入口返回时调用 `proc_exit`；CI 使用相同参数。

通过灰度入口发送已授权的 JSON / SSE 测试请求，检查业务响应、Observer / Consumer 的 `/metrics`、Kafka group lag，以及 Doris 中对应的 `events_raw`、`requests` 和 `consumer_batch_receipts`。

Observer 健康端口为 `9091`，Consumer 为 `9092`，均提供 `/livez`、`/readyz`、`/metrics`，可从受控终端通过 `kubectl port-forward` 访问。`readyz` 成功后，还需确认真实请求已经入库。

Consumer 按分区攒批，默认达到 5000 条、4 MiB 或等待 15 秒时写入；三个可配置上限分别为 20000 条、16 MiB、10 分钟，默认值保持不变。长时间攒批不阻止分区移交或等待缓冲清空后才巡检，撤销的未提交数据由新消费者从 Kafka 重放。批次字节预算不等于进程内存限制，需结合分区数和冻结编码开销配置资源。Doris 不可用时，Consumer 暂停相应分区并保留冻结批次；遇到未知 schema 时也会暂停，不会跳过。恢复位置落后于 Kafka earliest 时，系统会记录缺口并暂停，需按[恢复说明](docs/collection-components.md#consumer-恢复与统计边界)处理，不能跳到 latest 掩盖数据丢失。

Consumer 单批执行预算为 300 秒，覆盖冻结编码、多表导入、可见性核验和 Kafka offset 提交；攒批等待单独计算。每次 Stream Load 服务端超时为 30 秒，HTTP 客户端总超时为 60 秒；外层处理轮次预算为 330 秒，Kafka 再均衡超时为 360 秒。成功后立即继续，慢库或故障时可能延后其他分区处理及分区移交；退出仍取消在途操作。MySQL DSN 模板使用建连 10 秒、读取 30 秒、写入 10 秒，已有部署需同步更新 Secret 并重建 Consumer Pod。

Observer 只提供当前镜像内的一个 Wasm 版本。升级时，先发布 Observer，等待所有副本的下载摘要一致，再更新网关的 URL 和摘要配置。滚动升级期间，按旧摘要下载可能失败，采集允许暂时缺失；已加载的插件可以继续运行，但旧网关重启后不保证还能下载到旧文件。

首次启用、下载服务恢复、网关重启或扩容后，执行上述显式重推命令并核对采集效果。原样重复 apply 同一配置不保证触发 ECDS 重推；本项目不安装自动恢复控制器。版本回退时，先恢复对应的 Observer 镜像，再恢复对应的网关配置。

需要立即停止采集时，重新应用同一工作负载的关闭配置。关闭态直接使用 Lua 透传，不依赖 Wasm 下载、摘要或初始化：

```sh
kubectl apply -f "$DEPLOY_DIR/envoyfilter.disabled.yaml"
# 必要时移除采集过滤器，并核验原有鉴权和业务路由仍有效。
kubectl delete -f "$DEPLOY_DIR/envoyfilter.disabled.yaml"
```

同一命名空间中匹配标签的网关副本共用一个 EnvoyFilter，实例身份由各自运行时读取。升级时先按旧包清单删除按 UID 命名或固定名为 `gateway-observer` 的旧过滤器，再安装新版，避免重复采集；这会有短暂采集中断。修改选择器会生成新资源，需先移除旧清单对应的过滤器；正式与灰度网关应使用互斥标签。旧 JSON 中的 `gateway_instance_id` 已移除，配置必须与新版 Wasm 配套发布。关闭配置直接透传。启用态通过 ECDS 与 Lua 默认配置隔离加载等待和配置拒绝，但不承诺 Envoy 进程崩溃、OOM 等宿主故障下仍可转发。

本地集成结果仅覆盖本地环境。扩大灰度前，需在真实环境验证共享传输、解析和故障恢复；生产验收还包括性能、数据质量和回退检查。资源与容量目标见[当前实现方案](docs/gateway-request-collection-implementation.md)，已有本地证据见[验证记录](docs/spec/plan/gateway-collection-verification.md)。

## 本地 Kubernetes / Istio 部署验证

项目已在 Kubernetes 1.22.17 + Istio 1.13.5 上完成实际部署验证，并整理为 K8S-WASM-001 用例。测试将 Kafka、Doris、2 个 Observer 副本、Consumer、独立测试网关和合成鉴权 / 模型 fixture 全部部署到隔离 Kubernetes 命名空间。随后通过 Kubernetes Job 执行迁移后的 Go 集成测试，临时 Envoy 也使用独立 Pod。每次测试使用独立命名空间内的数据，不发布到原 `istio-system` 网关。

```sh
# 构建并部署完整测试环境，执行部署验收及故障回归。
make k8s-test
```

默认 context 为 `kind-kind`，测试命名空间为 `metering-wasm-verify`。Observer、Consumer、fixture、integration 镜像统一使用 Git tag 或 commit 短 hash 作为版本，测试 topic、消费组和诊断目录则使用随机 run-id。

测试结束后会保留资源和 `.tmp/k8s-collection/` 下的结果；再次执行时，会先清理归属于本测试的旧环境。隔离采集网关及临时 Envoy 使用原始 `istio/proxyv2:1.14.6`，不挂载或打包 Wasm 到采集网关。完整前置条件、断言和自定义参数见[测试用例](docs/kubernetes-collection-test.md)，实际结果见[验证记录](docs/spec/plan/gateway-collection-verification.md)。

```sh
kubectl --context kind-kind -n metering-wasm-verify get deployment,pod,svc
kubectl --context kind-kind -n metering-wasm-verify port-forward service/llm-token-stats-wasm-gateway 28080:8080
```

保持端口转发，在另一个终端发送合成 SSE 请求：

```sh
curl --noproxy '*' -N -H 'Host: wasm-verify.local' -H 'Authorization: Bearer synthetic-test-key' -H 'Content-Type: application/json' \
  --data '{"model":"fixture","stream":true,"messages":[{"role":"user","content":"synthetic Kubernetes verification"}]}' \
  http://127.0.0.1:28080/v1/chat/completions
```

该入口只用于合成验证，不提供真实 API Key 鉴权或模型调用。清理脚本删除本次测试命名空间及其中的 Kafka、Doris、测试数据和临时 Pod；本地诊断及原网关保留：

```sh
make k8s-clean
# 或直接运行独立脚本；重复执行安全。
python3 scripts/cleanup_k8s_collection.py
```

## 目录与文档

| 目录 | 内容 |
| --- | --- |
| `cmd/`、`internal/`、`pkg/` | 服务入口、内部实现与共享代码 |
| `plugins/gateway-observer/`、`third_party/proxy-wasm-go-sdk/` | 独立 Go 模块的 Wasm 插件及固定 SDK 扩展 |
| `api/`、`gen/` | Protobuf、事件 Schema 与生成代码 |
| `configs/`、`deploy/`、`migrations/` | 配置样例、镜像与部署模板、数据库迁移 |
| `tests/`、`testdata/`、`scripts/` | 单元与集成测试、合成样例、构建及运维辅助脚本 |
| `docs/`、`docs/spec/plan/` | 架构设计、实现计划与验证记录 |
| `dist/` | 忽略提交的二进制、Wasm 与摘要清单 |

- [组件运行说明：配置、协议、资源及恢复边界](docs/collection-components.md)
- [归属接口实现与后续对接边界](docs/spec/plan/host-service-provider-implementation.md)
- [网关采集实现方案](docs/gateway-request-collection-implementation.md)
- [Kafka 事件接入说明](docs/kafka-event-integration-guide.md)
- [Doris 数据库表职责与完整字段字典](docs/doris-database-schema.md)
- [Doris 部署与迁移说明](deploy/doris/README.md)
- [日 / 月汇总设计](docs/daily-monthly-summary-design.md)、[Doris 协调设计](docs/doris-summary-coordination.md)
- [API Key 鉴权设计](docs/api-key-auth-service-implementation.md)

## 日志排查

Observer、Consumer、usage-worker 通过环境变量 `LOG_LEVEL=debug|info|warn|error` 调整日志，默认 `info`，修改后重启生效。Wasm 暂仅输出 INFO/WARN/ERROR，`debug` 与 `info` 相同。日志为可读文本，外部调用错误带调用阶段、耗时和安全的底层原因；同类错误首次详细输出，之后每 30 秒汇总。正文、密钥及完整 DSN 不进入日志。

配置错误记录完整字段路径、具体原因和正确要求，数组带下标，数值错误带当前值；完整解码后每阶段最多汇总 32 条明细，并记录错误总数和省略数量。JSON 解码错误带可定位的字段和位置。凭据问题指出变量名与失败原因，不输出变量值。Wasm 配置错误明确记录透传动作。

已有网关需设置 `istio-proxy` 容器的 `LOG_LEVEL`，并在 Pod 模板的 `sidecar.istio.io/componentLogLevel` 注解中合并 `wasm:info`，保留其他组件设置后完成滚动；EnvoyFilter 会将该环境变量传入 Wasm。独立 Envoy 使用 `--component-log-level wasm:info`。完整命令、日志分级及有界输出说明见[组件日志与 LOG_LEVEL](docs/collection-components.md#组件日志与-log_level)。



## Wasm 采集插件的参数

**Wasm 采集插件的参数**，控制分片、旁路传输和资源保护。触发限制时会停止或跳过相关采集，业务请求继续转发。

| 配置项 | 当前值 | 含义 |
|---|---:|---|
| `request_body_capture_enabled` | **false** | 显式开启请求体有界旁路发送，Observer 估算输入 token 并仅写请求事件；不改写正文。 |
| `chunk_bytes` | **16 KiB** | 每次旁路采集的响应正文分片上限。较大的响应回调会拆成多个采集帧。单位为字节。 |
| `response_body_max_bytes` | **8 MiB** | 单个请求允许累计采集的**响应正文**上限。超过后停止该请求的采集。 |
| `ack_timeout_ms` | **2 秒** | 已发送批次等待 Observer 累计确认的超时。最早未确认批次超时后，关闭对应共享传输，其承载的观察会受到影响。 |
| `end_ack_timeout_ms` | **2 秒** | 记录业务结束的 End 帧后，等待该观察关闭确认的时间。超时后清理该观察。 |
| `observation_max_ms` | **30 分钟** | 单条观察的最长持续时间，可配置范围 1–3600000 ms（最多 1 小时）。从请求头进入时开始计时，包含上传、上游处理和流式响应阶段。 |
| `tick_ms` | **10 毫秒** | 插件定时任务的调度间隔，用于发送未满批的数据、检查超时、分批清理等。实际执行可能受 Worker 忙碌影响。 |
| `metadata_max_bytes` | **6 KiB** | 单条非正文采集帧的编码大小上限，包括 Start、响应头、End 等。它不限制业务 HTTP 请求头总大小。 |
| `ack_max_bytes` | **32 KiB** | Wasm 接收的单条 ACK 批次消息大小上限。超限会按采集协议错误处理。 |
| `pod_max_observations` | **131072 条** | 单 Pod 内所有 Worker 合计允许保留的观察数量，包含业务已结束但尚未完成确认或清理的观察。达到上限后，新请求跳过采集。 |
| `pod_inflight_bytes` | **256 MiB** | 单 Pod 所有 Worker 合计的旁路数据逻辑额度，覆盖待发送及已发送未确认的数据，并包含编码开销的保守计账。 |
| `pod_inflight_messages` | **524288 条** | 单 Pod 合计允许的待发送及未确认**采集帧数量**，不是业务请求数，也不是 gRPC 批次数。 |
| `transport_streams_per_worker` | **4 条** | 每个 Envoy Worker 使用的长期双向 gRPC 传输流数量。多个请求共享这些流；不等于独立 TCP 连接数。 |
| `transport_batch_max_bytes` | **32 KiB** | 单个发送批次的编码大小上限，包含协议封装。 |
| `transport_batch_max_frames` | **128 帧** | 单个发送批次最多容纳的采集帧数量。同一批次可以包含多个请求的数据。 |

批次达到**字节上限或帧数上限**时发送；未满批的数据由约 10 ms 的 tick 刷新。

观察时长只在 Wasm 配置。Observer 已移除 `max_observation_ms`，内部固定 1 小时＋5 秒兜底清理；正常收到结束或取消时立即清理。更新旧部署需删除 Observer 配置中的该字段，并先更新 Observer、再更新 Wasm。

需要特别注意：

- **1M 输入上下文不受 8 MiB 限制**：请求正文完全透传，`response_body_max_bytes` 只限制响应采集。
- **2 秒 ACK 超时不是业务请求超时**：60 秒的流可以正常采集，只要旁路批次持续得到确认。
- **256 MiB 额度不等于 RSS 上限**：Wasm 堆、固定缓冲和 Envoy native 状态还有额外占用，仍须验证“启用减去未启用”的 RSS 增量。
- 当前实现存在硬校验：例如 `metadata_max_bytes` 必须为 **6144**、`transport_batch_max_bytes` 必须为 **32768**，不能任意调大。

具体定义见[配置校验代码](/root/src/llm-token-stats/pkg/gatewayconfig/config.go:89)。

请求输入计数使用 Observer 的 o200k_base 有界分词池，Wasm 默认关闭请求体采集。开启后只写正式 request_started 的 usage.input_tokens，source=estimated；响应仍只使用服务端 usage，汇总不使用请求估算。配置、事件顺序与上线步骤见[请求输入 token 估算](docs/request-body-tokens.md)，历史本地 RSS 结果见[原型阶段报告](docs/spec/plan/request-body-token-prototype-verification.md)。

### Observer 异步直写 Doris

生产配置可参考 [Observer 直写样例](configs/observer.doris.production.example.json)。在 Observer 配置中设置 `observer.output_mode=doris` 并提供独立 Doris DSN，使用 [Observer StatefulSet](deploy/observer/observer.yaml) 时通过 `llm-token-stats-observer-doris` Secret 注入 DSN。新部署使用 `make package` 生成的默认 Doris 直写清单，Kafka 资源位于 `options/kafka/`。Compose 联调使用 `make local-up LOCAL_COLLECTION_ARGS='--observer-output-mode doris'`，已有联调栈可用 `OBSERVER_CONFIG_FILE` 指向同时保留旧目标配置的文件。查看 [攒批参数、存量升级与切换步骤](docs/collection-components.md#observer-直写-doris)。

直写时，已落盘的事件在 SQLite 中等候。默认最多等待 1 分钟，每批最多选取 10,000 条载入内存，积压可以超过 20,000 条。Doris 恢复后，Observer 会从原 PVC 逐批补写；攒批等待时间到期会触发尾批发送。每次 Stream Load 请求的服务端超时为 30 秒，HTTP 客户端超时为 60 秒，整个批次的一次处理共用 300 秒。确认失败会保留冻结批次并退避重试，后续批次在本副本的 PVC 上等待。详见[积压示例、超时与补写条件](docs/collection-components.md#observer-直写-doris)。
