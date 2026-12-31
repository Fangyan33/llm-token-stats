# 独立 Envoy 推理池

每个 release 部署独立发行包 `01_application/40-applications.yaml` 中的整套推理池。入口 Service、ConfigMap 和 StatefulSet 使用 release 名，网关 Headless Service 带 `-headless` 后缀，成员 ConfigMap 带 `-upstreams` 后缀。每个 Pod 运行 Envoy、Observer、Counter Service 和 Discovery，默认两个副本。每个池常驻一个带 `-epp` 后缀的 EPP 副本。所有对象均在 release 命名空间内。

通过 `discovery.resources` 统一设置网关和 EPP Pod 中 `discovery` 与 `init-eds` 容器的资源。每个容器默认请求 50m CPU 和 64Mi 内存，上限为 500m CPU 和 256Mi 内存。

默认开启节点软反亲和，调度器按 `kubernetes.io/hostname` 将同一推理池的 Envoy 副本尽量分散到不同节点。可用节点不足时允许多个副本共用节点。`envoy_anti_affinity.weight` 默认为 100，取值范围为 1–100。设置 `envoy_anti_affinity.enabled=false` 可关闭该规则。

## 安装

使用 Helm 3。先按[公共 Chart 手册](../standalone-common/README.md)在目标命名空间安装一次共享资源，再为每个推理池安装本 Chart。Helm 部署无需应用发行包的 01_application 清单。

- 将发行包中的镜像导入节点。包内 Chart 已写入本次构建的项目镜像版本，若使用私有仓库，可覆盖各组件的 repository。Envoy 镜像需内置 /usr/local/bin/discovery 和三个 Wasm。
- 安装前准备 EPP v1.1.0 镜像，离线打包时使用 `--enable-epp` 将其归档。升级时移除旧的 epp.service_account_name 配置。

默认创建与 release 同名、同命名空间的 Istio Gateway 和 VirtualService。需要集群已安装 Istio CRD，入口网关标签为 `istio: ingressgateway`。无需 Istio 入口时，安装或升级加 `--set istio.enabled=false`，仍可通过池 Service 访问。

Gateway 在 HTTP 80 端口接收请求，VirtualService 将所有路径转发到同名的池 Service。`istio.hosts` 为空列表时使用 `<release>.<namespace>.paic.com.cn`，例如 `deepseek.ai.paic.com.cn`。以下配置会替换默认域名，两个资源共用该列表。请将域名解析到入口网关。

```yaml
istio:
  enabled: true
  hosts:
    - deepseek.example.com
    - deepseek-alt.example.com
```

安装时必须在 values 指定三个身份字段，即使启用了服务查询也要填写。两个 ID 各不超过 128 字节，名称不超过 512 字节。入口服务名自动使用命名空间与 release 名组成的 namespace/name，端口固定 8080。升级时删除旧的 service.port。

将下列示例保存为 pool-values.yaml，并替换为实际值。

~~~yaml
service_id: "svc-001"
provider_id: "provider-001"
provider_name: "智能推理平台"
~~~

observer.config.service_lookup.uri 非空时，服务和供应商信息全部取自查询响应。Counter Service 和 Observer 分别使用同一套配置发起查询。未启用客户查询时，从有效授权响应提取客户信息，详见[身份来源](../../docs/spec/identity-lookup.md)。

从仓库根目录执行以下命令。

```sh
kubectl -n ai label pod model-0 model-1 sfe-inference-pool=deepseek
helm upgrade --install deepseek helm/standalone-envoy -n ai -f pool-values.yaml
kubectl -n ai rollout status statefulset/deepseek
kubectl -n ai get endpoints deepseek deepseek-headless
```

默认入口为 `deepseek.ai.svc.cluster.local:8080`，上游端口为 8000。两个 Wasm 的业务身份为 `ai/deepseek` 和入口 Service 端口。以下示例在该池的 values 文件中设置 Observer 和上游选择器。

```yaml
observer:
  config:
    cluster_name: ai-cluster
    deployment_environment: prd
    output_mode: doris
    doris_batch:
      flush_interval_ms: 60000
upstream:
  members:
    pods:
      - selector:
          app: vllm
          model: deepseek
        port: 8000
```

同一选择器中的所有键值必须同时匹配。标签值使用字符串。卸载使用 `helm uninstall deepseek -n ai`，保留公共资源和其他池。

### 每池 Observer 配置及升级

每个 release 生成 `<release>-observer` ConfigMap，并挂载为 `/config/observer.json`。通过 `observer.config` 配置采集参数。监听地址固定为 127.0.0.1:9090，健康端口为 9091。身份查询令牌从可选的 `observer.lookups_secret` 读取。使用 Kafka 时，先在[公共 Chart](../standalone-common/README.md#共享-kafka-地址和-topic) 配置 `kafka.bootstrap_servers` 和 `kafka.topic`，准备好 Kafka 和 Consumer，再设置 `observer.config.output_mode: kafka`。升级旧池时，先将地址和 Topic 迁入公共配置，删除推理池 values 中的 `observer.kafka`，使用完整的推理池 values 执行 `helm upgrade --reset-values`。修改 Observer 配置后执行 Helm 升级，仅滚动该池的网关。

从 0.3 升级先安装公共 Chart，迁移原有 Redis、Doris 连接信息，删除推理池 values 中的 `redis`、`observer.config_map`、`observer.doris_secret`。将旧 observer.json 中的 observer 段迁入 observer.config，省略固定的 listen、health_listen、spool_dir 和 wasm_download。使用当前源码构建的 Observer 镜像并指定实际 tag，旧镜像无法读取公共 ConfigMap 注入的 `DORIS_FE_URL` 和 `DORIS_DATABASE`。两者优先于文件，未设置时沿用文件。逐池排空后使用完整的新 values 执行 `helm upgrade --reset-values`，避免复用旧字段。

### 热更新上游实例

省略 `upstream.members` 时，默认选择带 `sfe-inference-pool=<release 名>` 标签的 Pod，端口为 8000。显式配置成员会整体替换默认规则，仅配置 external 时不会附加默认 Pod。旧版 values 中的 `upstream.selector` 和 `upstream.port` 已移除，升级前请按上例将它们迁入同一条 Pod 规则。已有 members 时直接删除两个旧字段。

Pod 必须位于 release 命名空间。每条规则可独立设置 health_check，省略或设置 enabled 为 false 时不主动探测。修改探针随成员配置热更新。

```yaml
upstream:
  members:
    pods:
      - name: model-0
        port: 8000
        health_check:
          enabled: true
          type: http
          port: 8080
          path: /health
          interval: 5s
          timeout: 2s
          healthy_threshold: 2
          unhealthy_threshold: 3
      - selector:
          tier: long
        port: 8100
    external:
      - host: inference.example.com
        port: 9000
        health_check:
          type: tcp
          interval: 10s
```

日常拉入拉出执行 `kubectl -n ai edit configmap deepseek-upstreams`，修改 upstreams.yaml。Envoy 和 EPP 分别通过本地文件更新，无需滚动。将变更同步到 Helm values，避免后续升级覆盖。去重、空池和故障规则见[成员管理](../../docs/standalone-deployment.md#成员管理与验证)。

### 本地存储和升级

Observer 将 SQLite 写入每个 Pod 自己的 emptyDir，不创建 PVC。容器重启时保留，Pod 删除或滚动更新会清空本地数据。升级前请排空未投递记录。旧版带 PVC 的 StatefulSet 需要重建，旧 PVC 请在确认数据后另行处理。由旧 Chart 的单容器 Deployment 迁移时，先准备好公共配置和 Secret，建议通过新 release 验证并切流。

## 入口访问日志

将推理池的 `access_log.enabled` 设为 `true` 并升级 Chart 后，Envoy 在 8080 入口请求结束时向标准输出写入 JSON 日志。默认关闭。日志包含 `logic-request-id`、`x-request-id`、开始时间、方法、响应码、耗时、上游地址和响应标志。`logic-request-id` 对应 Doris 的 `logical_request_id`，按 `observer.logical_request_id_headers` 顺序取第一个有效值，缺失时为 `null`。`x-request-id` 独立记录。

## 认证服务

默认关闭。使用 `make package` 生成的 Chart 和镜像，设置 `auth.enabled=true` 后，每个 Envoy Pod 增加一个认证容器。Auth Wasm 在限流和采集之前调用 `127.0.0.1:8082` 的 [POST /authorize](../../docs/spec/api-key-auth.md)。入口身份为命名空间和 release 名，例如 `ai/deepseek`。

```yaml
auth:
  enabled: true
  host: ""
  port: null
  timeout_ms: 100
  env:
    - name: LOG_LEVEL
      value: "info"
    - name: AUTH_TOKEN
      valueFrom:
        secretKeyRef:
          name: llm-token-stats-auth
          key: token
```

`auth.env` 默认为 `[]`，仅在启用认证且 `auth.host` 为空时注入 `auth-service` 容器。按 Kubernetes `env` 列表填写，普通值使用字符串，凭据用 `valueFrom.secretKeyRef` 引用同命名空间中已有的 Secret。也可用 `valueFrom.configMapKeyRef` 引用 ConfigMap。上例中的变量供自定义镜像使用，使用模拟器时可省略整个 `env` 列表。Chart 自动设置 `PORT`，请通过 `auth.port` 调整端口，禁止在 `auth.env` 中重复指定。

**默认镜像仅供测试。** 使用 `x-sfe-api-key` 或 Bearer 传入 `key-high` 或 `key-high-b` 获得 high，`key-middle` 和 `key-low` 分别获得 middle 和 low。缺少 Key 返回 401，其他 Key 返回 403。模拟器不区分用户和推理池。

生产环境应设置 `auth.image.repository` 和 `auth.image.tag`，替换为实现同一协议的服务。容器应在回环地址监听环境变量 `PORT` 指定的端口。设置 `auth.host` 后改用外部服务，不创建认证容器，默认端口为 8080。两种方式均可用 `auth.port` 覆盖端口。升级时检查旧 values 是否保留了 8080，该端口已由 Envoy 监听。仅在可信网络使用 HTTP。

加载失败、超时或服务异常时放行，部署后用已知拒绝样例核对。仅使用源码 Chart 时请自行指定包含认证 Wasm 的网关镜像和匹配的认证镜像。

启用认证后，网关始终清除客户端传入的两个调度头，仅在开启排队时将可信调度头传给 EPP。授权通过可返回 `{"allowed":true,"reason":"authorized","inference_tier":"high"}`，Wasm 写入 `x-inference-tier` 和 SHA-256 摘要形式的 `x-llm-d-inference-fairness-id`。未知或缺失等级使用 middle，豁免及故障使用 middle 和 anonymous。调度头不会转发到模型。

从仓库根目录执行 `make test-standalone-auth`，需安装 Helm 3、PyYAML 和 grpcio-tools。该测试用 Docker 启动独立 Envoy，以回环 HTTP mock 验证认证、限流、picker 和模型请求，不验证 EPP 内部出队顺序。

## 选址策略

从旧版升级到 0.8.0 首次需要滚动更新网关，已有 EPP 也需要更新。之后只改策略或评分权重时，Envoy 和 EPP 都保留原 Pod（会话亲和的启用/停用例外，见下文）。使用同一版 Chart 和原有部署参数，例如切换到[等待请求数选址](examples/waiting_requests.yaml)：

```bash
helm upgrade deepseek helm/standalone-envoy -n ai --reuse-values --set routing.strategy=waiting_requests
```

Envoy 通过文件 RDS 加载 `routes.yaml`，两个原生负载均衡集群共享同一份模型 EDS。关闭排队且使用原生策略时跳过调度正文读取和 EPP 调用。每个 EPP 副本仍每 500 ms 从每个模型实例的 `/metrics` 抓取一次指标。所有策略均显式配置 `utilization-detector`，指标过期阈值为 1500 ms，覆盖三个采集周期。仅启用优先级排队时才应用队列深度和 KV Cache 的自定义阈值。EPP 预加载上下文、运行请求数、等待请求数、KV Cache 插件和最高分选择器，通过 `--watch-config-file` 重载固定名称的 `default` 调度配置。

`epp.log_level` 默认为 `4`，可按 `eppRequestID` 查看过滤结果、逐实例评分和最终选择。设为 `2` 可减少日志量。修改日志级别会滚动更新 EPP。

Kubernetes 异步投递两份 ConfigMap，升级成功到所有副本生效之间可能短暂使用旧策略。核对各 Envoy 的管理端口 9901 上 `/stats?filter=rds.pool.version_text` 和 EPP 日志中的 `config reload completed` 结果，再用实际请求验证选址。仅改权重时 RDS 版本不变。EPP 拒绝不支持的热更新时继续使用上一次有效配置。

开关优先级队列、调整已启用的队列参数或修改上下文标签名时，仅滚动更新 EPP。更新期间最多短暂并存两个 EPP，排队状态不共享、不迁移，旧实例退出时未完成的调度可能回退到原生选址。已开始转发的 SSE 由原网关和模型继续处理。

| routing.strategy | 行为 |
|---|---|
| least_request | 默认与发行包一致，按 Envoy 本地活跃请求数选择实例。开启排队后仍由 Envoy 选址 |
| round_robin | 由 Envoy 轮询。开启排队后仍由 Envoy 轮询 |
| running_requests | 从模型推理端口的 HTTP /metrics 读取 vllm:num_requests_running，运行请求较少的实例得分高 |
| waiting_requests | 以 `queue-scorer` 对模型的 `vllm:num_requests_waiting` 评分，优先选择等待请求较少的实例，可独立于优先级排队使用 |
| kv_cache | 从模型推理端口的 HTTP /metrics 读取 `vllm:kv_cache_usage_perc`，优先选择 KV Cache 利用率低的实例 |
| context_length | 根据估算输入 Token 数和模型 Pod 上的 llm-d.ai/context-length-range 标签过滤并评分 |
| weighted | 上下文范围过滤后按上下文匹配分、运行请求数得分和可选的等待请求数及 KV Cache 得分加权求和，最高分胜出，同分轮询 |

单独按 KV Cache 利用率选址时，使用 [kv_cache.yaml](examples/kv_cache.yaml)。无需开启排队。

```yaml
routing:
  strategy: kv_cache
```

模型上报 0 到 1 的利用率，EPP 按 `1 − 利用率` 评分。例如 20% 得 0.8 分，80% 得 0.2 分，优先选择前者。最高分相同的实例轮询。`routing.priority_queue.kv_cache_threshold` 只参与排队判断，不会按阈值剔除实例。指标缺失时沿用 EPP 原生处理，短时间内可能仍选中原实例，不能依赖缺失指标触发轮询。

上下文标签示例为 `0-8192` 和 `8193-131072`，两端都包含。无范围标签的实例仍可入选。估算值可能与模型 tokenizer 不同。权重是 1 到 100 的整数，无需合计为 100。同时省略 `routing.weights.waiting_requests` 和 `routing.weights.kv_cache` 时，weighted 仍只使用上下文和运行请求数两项评分。以下示例同时启用四项评分和优先级排队。

```yaml
routing:
  strategy: weighted
  weights:
    context_length: 8
    running_requests: 4
    waiting_requests: 6
    kv_cache: 2
  priority_queue:
    enabled: true
    priorities:
      high: 100
      middle: 0
      low: -10
```

### 基于 Session ID 的会话亲和

默认关闭，不改变现有选址策略。需要 llm-d-router EPP v1.1.0（Chart 默认镜像）。与现有可选权重一致，仅在 `routing.strategy: weighted` 且 `routing.weights.session_affinity` 存在时启用；省略该权重即停用，其他策略忽略该权重。可与优先级排队并用。

在满足下述可信入口要求后，添加 [session_affinity.yaml](examples/session_affinity.yaml) 中的配置：

```yaml
routing:
  strategy: weighted
  context_length:
    label: llm-d.ai/context-length-range
  session_affinity:
    header: x-session-id
  weights:
    session_affinity: 1
    running_requests: 4
    context_length: 8
```

- 仅使用 `session-affinity-scorer`，不增加硬过滤器。已绑定的实例获得额外评分，其他候选实例仍可由负载评分胜出；`routing.weights.session_affinity` 为 1–100 的整数，示例为 1。亲和权重相对过大时会让负载评分难以改变选址结果。
- EPP 使用 `session_id` 算法，第一次请求按原策略选择实例，EPP 进程内建立会话映射；键未绑定、过期或原实例不存在时可回退原策略。并发首次请求、触发故障回退、被已有过滤条件排除、EPP 重启与滚动更新时不能保证命中原实例；不保证实际模型请求完成或命中 KV Cache。映射不跨 EPP 副本共享，不是强一致哈希或身份授权机制。
- 闲置映射的过期时间固定为 300 秒，清理周期固定为 10 秒。EPP 不提供本 Chart 可配置的映射数量上限，应在入口限制会话创建速率和并发。
- `header` 为专用小写请求头（例如 `x-session-id` 或 `x-app-session-key`，最多 64 字节），不得复用凭据、身份、请求日志或其他调度头。Envoy 仅将单值、1–128 字节且由字母、数字、下划线、点或连字符组成的键复制到本机 picker 请求，随后按原有路径调用 EPP；请求缺失、重复或非法键均按原策略处理。启用后该专用内部选址键会从实际模型请求移除，包括原生回退路径；如果模型（如 SGLang）需要业务会话头，请为亲和另选独立的内部键，其他业务请求头保持原行为。关闭后不消费配置头。不会向 EPP 增加 API Key 或身份请求头，不返回会话 Token。
- **可信入口要求：** 设置会话亲和权重前，请确认可信入口与网络隔离已落实；Chart 不自动实现此认证或隔离。无论是否启用内置 auth，都必须由受信任、身份认证后的入口删除外部请求中的所有同名头，再按已认证租户（必要时再按用户）与授权业务会话生成稳定的、不透明且不同租户不可互撞的键（例如使用服务端密钥 HMAC-SHA256 对无歧义编码的身份范围和会话 ID 生成十六进制摘要）。禁止客户端直连推理池或 EPP，使用网络访问控制限制入口和 EPP 的可达范围；不要传原始 API Key、认证 Session Cookie、用户 PII 或客户提供的未验证 Session ID。内置 Auth 不替你签发此会话键，且可能故障放行。该功能只影响选址，不提供租户/数据隔离，不能防止错误复用 KV。
- 启用、停用或改名会更新 Envoy 和 EPP 的 Pod 模板；仅修改已启用的亲和权重可走 EPP 配置重载。升级时会话映射可能丢失，且两份配置异步投递。由没有该配置的旧 Chart 升级时，使用完整 values 文件并采用 `helm upgrade --reset-values`。

## 排队和故障处理

关闭内置认证且启用排队时，只允许可信入口访问网关。入口必须清除客户端自带的调度头，认证后写入 `x-inference-tier` 和 `x-llm-d-inference-fairness-id`（脱敏的 Key 身份），并防止绕过入口直连。缺失或未知等级使用 middle，缺失身份使用公共身份。等级值必须互异，数值越大越先出队。同级按身份轮询，同一身份先进先出。已运行的请求不被抢占。多个网关同时获得选址结果时，网络时延可能影响模型接收顺序。

开启排队会为 llm-d-router v1.1.0 启用实验插件 qos-contract。EPP 对每个实例取等待数与阈值之比、KV 缓存使用率与阈值之比中的较大值，再按池内实例求平均。默认使用 vllm:num_requests_waiting 和 vllm:kv_cache_usage_perc，阈值分别为 5 和 0.8。指标缺失或过期可能导致等待。默认排队上限为 500 个请求、1 GiB 和 10 秒，内存用量还包括 Envoy 正文副本等开销。队列满、超时或调度失败时回退池内原生策略，回退请求可能先于排队请求到达模型。

选址仅覆盖带 Content-Length、非空、未压缩、最多 8 MiB 的 POST 请求，路径为 /v1/chat/completions、/v1/completions、/v1/embeddings、/v1/responses。其余请求使用池内原生策略（least_request 使用最少请求，其余使用轮询）。仅在可信网络使用，EPP 收到正文副本，不接收 API Key 请求头。模型侧不接收调度控制头。EPP 不转发业务，实际请求只下发一次。池内实例须能互相兜底，硬性隔离请分池。空池由 Envoy 返回 503。

采集与限流通过独立 ECDS 加载，加载失败使用 Lua 透传。Envoy 在 Pod 内通过 127.0.0.1:9090 连接 Observer，通过 127.0.0.1:8081 连接 Counter Service。依赖故障放行，正常策略拒绝保留 429。就绪探针只检查监听端口，部署后还应检查 Wasm 加载日志、实际采集事件、限流和模型命中情况。

## 验证

部署完成后在仓库根目录执行，显式指定目标 Release。上游支持默认模型时可省略 `MODEL`。

```sh
make smoke-test-standalone CONTEXT=my-cluster NAMESPACE=ai RELEASE=deepseek MODEL=deepseek-v3
```

默认不改规则。共享并发拒绝测试会临时影响整个池的共享额度，仅在维护窗口显式开启。已有池可通过 `GROUPS=queue ENABLE_QUEUE_TEST=true` 临时启用 EPP 排队并制造饱和，会滚动更新整个池两次。维护窗口要求、专用 Key、Doris 查询、恢复及全路由隔离验证见[冒烟测试手册](../../docs/testing-guide.md#独立-envoy-部署后冒烟测试)。

在 Chart 目录执行以下命令。渲染测试依赖 PyYAML。

```sh
helm lint --strict ../standalone-common --set doris.dsn=synthetic
helm lint --strict . -f ../../pool-values.yaml
python3 tests/test_render.py
helm template deepseek . -n ai -f ../../pool-values.yaml -f examples/priority_queue.yaml
```

## 请求头与正文采集

`observer.user_id_header` 和 `observer.api_key_header` 由 Auth、Rate Limiter 和 Observer 共用。修改任一列表会同时改变三个插件的身份来源，列表顺序决定读取优先级。只填写请求头名称。默认从 `x-sfe-user-id` 读取 UID，按 `x-sfe-api-key`、`Authorization` 的顺序读取 API Key。

`observer.logical_request_id_headers` 供 Observer 和入口访问日志共用，`observer.extra_request_headers` 仅用于 Observer 采集。不要在额外采集的请求头中加入凭据。

正文采集默认关闭。要保存指定字段，在池的 values 文件中同时开启采集并配置选择器，例如：

```yaml
observer:
  request_body_capture_enabled: true
  config:
    request_body_selectors:
      - alias: temperature
        path: /temperature
      - alias: first_role
        path: /messages/0/role
    request_body_value_max_bytes: 1024
```

开启后，网关向 Observer 旁路发送请求正文。Observer 按 JSON Pointer 提取字段，以唯一的 `alias` 作为 `request_started.request_body` 的键。默认空列表不保存选中字段，仍可解析模型名并估算输入 Token。最多配置 64 项，每个值默认最多保存 1024 字节。只选择非敏感字段，避免选择包含正文或密钥的对象和数组。详见[请求采集规格](../../docs/spec/request-collection.md)。

## 流式请求用量注入

该功能默认关闭。使用包含新版 gateway-observer Wasm 的 Envoy 镜像，在 values 中开启以下选项。

```yaml
observer:
  inject_stream_usage_enabled: true
```

网关只处理命中采集规则的未压缩 `POST /v1/chat/completions` JSON 请求。当 `stream: true` 且缺少 `stream_options.include_usage` 时，网关补入 `true`。客户端显式传入的 `false` 会保留。此功能独立于正文采集，无需修改 Observer 服务配置。

网关需要读完正文才能判断是否为流式请求。分片正文最多等待 500 ms，单请求上限 512 KiB，每个 Pod 的独立缓冲预算为 128 MiB。超限、超时或注入失败时发送原正文。候选请求会移除 `Content-Length`，即使最终未注入，HTTP/1.1 上游也可能收到分块传输。启用前请确认上游兼容该选项和分块传输。

## 拒绝事件采集

`observer.rejection_events_enabled` 默认开启，覆盖 Auth 和 Rate Limiter 的本地拒绝。认证仍由 `auth.enabled` 独立控制。先升级 Observer，再升级网关。每次拒绝沿用现有 `request_started` 和 `usage_observed` 两条事件，仅响应行记录 `http_status`，无需数据库迁移。可用 `--set observer.rejection_events_enabled=false` 关闭。详见[网关本地拒绝事件](../../docs/spec/gateway-collection.md#网关本地拒绝事件)。
