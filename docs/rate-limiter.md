# 并发限流

限流 Wasm 根据网关实际选择的 Kubernetes Service 和端口向 Counter Service 申请租约。Redis 持有规则和租约，长请求在进行中续约，结束后释放。现行规则与窗口定义见[Service 端口并发限流规格](spec/service-concurrency-pools.md)。安装、升级和回滚使用[主仓库离线包](offline-deployment.md#按需部署并发限流)。

在仓库根目录执行 `make build-rate-limiter` 构建 Counter Service 和 Wasm，执行 `make test-rate-limiter` 运行限流单测，执行 `make package` 生成统一发行包。真实 Istio 验收见[限流测试清单](collection-testing.md#并发限流-e2e)。

Counter Service 当前提供下文的并发配置和租约接口。按用户限制 token 用量是同一服务的拟实现扩展，接口和升级方式见[用户 token 配额扩展](#用户-token-配额扩展拟实现)。

## 插件配置

实际生效配置内嵌在 `deploy/rate-limiter/rate-limiter-envoyfilter.yaml`，独立示例文件不会自动被插件读取：

```yaml
# 省略或 [] 时跳过限流；* 匹配所有合法 DNS 域名。
accepted_request_hosts: ["*"]
# accepted_request_hosts:
#   - api.example.com
#   - "*.example.org"
distributed_limit:
  enabled: true
  backend: counter_service
  counter_service:
    cluster: counter-service
    acquire_path: /acquire
    release_path: /release
    renew_path: /renew
    timeout_ms: 5000
    lease_ttl_ms: 30000
error_response:
  status_code: 429
  message: Concurrent request limit exceeded
```

限流和采集各自配置 `accepted_request_hosts`。网关使用 `:authority` 匹配精确 DNS 域名、各级子域通配符（如 `*.example.org`）或 `*`。子域通配不包含根域。请求域名忽略大小写、末尾点及合法端口，名单中的域名不能带端口。空名单、未命中、IP 或无效域名直接转发。非法名单会禁用限流并记录配置错误。

升级时删除旧 `domains` 字段，将域名列表写入新字段。旧部署省略名单或使用空名单时，如需继续对所有 DNS 域名限流，请显式配置 `accepted_request_hosts: ["*"]`。

`cluster` 指向 Counter Service 的 Envoy cluster，与业务上游的 cluster 不同。`timeout_ms` 控制异步 HTTP 等待，未设置或超过5000ms时使用5000ms；独立看门狗最多每100ms检查一次，恢复仍依赖 Envoy 事件循环正常运行。`lease_ttl_ms` 默认30000ms且必须为正数；续约间隔为TTL的三分之一。TTL是异常回收窗口，不是业务请求的最长时长。

### 服务身份和规则

额度配置只接受 `namespace/name`，例如 `ai/inference`。`port` 必须填写 Service 的 `spec.ports[].port`，不填写 Pod 的 targetPort。例如 `port: 80 → targetPort: 8000`，额度配置应使用80。

VirtualService 的 `destination.host` 可以使用短名或FQDN。位于 `ai` 命名空间的 VirtualService 使用 `host: inference` 时，Istio会解析为 `inference.ai.svc.cluster.local`；Counter Service 将对应 outbound cluster 转为 `ai/inference`。短名称的命名空间由 VirtualService 自身决定。

Counter Service 的 `KUBERNETES_CLUSTER_DOMAIN` 默认 `cluster.local`，可配置其他集群域。仅识别 `outbound|port|subset|service.namespace.svc.<集群域>`；非Kubernetes目标或不能识别的目标正常放行，不访问Redis、不分配租约。

并发按在途 HTTP 请求计数。同一服务端口下，具体 API Key 优先使用自己的独立槽，用满后再申请空 Key 规则定义的共享槽。未携带 Key、所有 API key 候选无效、独立规则未配置、已禁用或处于窗口外的请求，直接申请共享槽。

至少有一条规则生效且没有可用槽位时，Counter Service 返回策略拒绝。独立规则和共享规则均未生效时，请求直接放行。规则按请求到达 Counter Service 时的东八区时间生效。配置变更和时段切换影响后续申请，已有请求继续在原池续约和释放。

### 配置管理 API

使用 PUT `/config` 创建或更新规则。先写入服务端口的共享规则，再写入独立规则。

```bash
curl --fail-with-body -X PUT http://localhost:8080/config \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"max_concurrent":20,"enabled":true}'

curl --fail-with-body -X PUT http://localhost:8080/config \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key":"key001","periods":[{"start":"09:00","end":"18:00","max_concurrent":10}],"enabled":true}'
```

- `service` 必须为合法的小写 `namespace/name`，不接受裸名称、FQDN或通配符。
- `port` 必须为 1 至 65535 的整数，`enabled` 必须显式提供布尔值。
- `periods` 和顶层 `max_concurrent` 二选一。每项上限必须是非负整数，`0` 表示该池此时没有可分配的槽。顶层上限表示全天，也可写为 `"periods": [{"max_concurrent": 20}]`。
- 时段使用 `HH:mm`，每日重复，含起点、不含终点，支持跨午夜。省略一项的两个时间端点表示全天。拒绝重叠时段、起止相同、只填写一个端点和空数组。未覆盖的时间内该规则不生效。
- 写入独立规则前须存在同端口的共享配置。共享规则可以禁用。删除共享配置前须先删除该端口的全部独立配置。
- `api_key` 保持原始字节，不去空格或改大小写。`api_key_hash` 可选，携带时必须严格等于该Key的SHA256小写十六进制摘要。
- `description` 省略时保留原值，非空字符串覆盖，空字符串清空。字段出现时不接受null；非法写入不会修改Redis。
- 接口不包含 `domain` 或 `tier` 字段；未知字段和查询参数返回400。

查询、删除使用同一组身份参数：

```bash
curl --get http://localhost:8080/config \
  --data-urlencode 'service=ai/inference' --data-urlencode 'port=8000' \
  --data-urlencode 'api_key=key001'

curl -X DELETE 'http://localhost:8080/config?service=ai/inference&port=8000&api_key=key001'
curl 'http://localhost:8080/configs?cursor=0&limit=100'
```

GET `/config` 和 `/configs` 的对象包含 `service`、`port`、`api_key_hash`、`periods`、`enabled`、可选description和更新时间，不返回明文Key。列表只支持cursor/limit；即使某页为空，也要根据返回的cursor继续，直到`"0"`。不存在的单项查询返回404。

编辑具体Key规则时需提供原始Key，不能把查询对象直接PUT回去：查询没有明文Key，返回对象也包含仅供读取的更新时间。批量导入使用JSON数组，每项按PUT契约填写：

```bash
scripts/import-service-configs.sh -f rules.json -u http://localhost:8080
```

脚本依赖 jq 和 curl，先导入共享规则，再导入独立规则。失败立即退出，日志省略明文 API Key。完整示例见[并发限流设计](spec/service-concurrency-pools.md)。

### 运行时 API 和 Redis

Wasm 调用 POST `/acquire`：

```json
{
  "upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
  "api_key": "key001",
  "ttl_ms": 30000
}
```

`upstream_cluster` 必须为1～1024字节，`ttl_ms`必须为正整数。Wasm读取不到目标、目标为空或过长时直接放行。服务转换全部位于Counter Service，不接受请求中的service/port覆盖转换结果。

成功占用额度返回 `allowed=true`、`lease_id`、`max_concurrent` 和 `current_count`；没有匹配规则或目标不能识别时只返回 `{"allowed":true}`。明确超限返回HTTP200、`allowed=false`、`reason=limit_exceeded`。POST `/renew` 接收 `lease_id`、`ttl_ms`，POST `/release` 接收 `lease_id` 和可选 `api_key`；释放与续约均通过租约指针定位额度池。

```text
rl:service:config:<namespace/name>:<port>:<sha256(api_key)>  Hash
rl:service:leases:<namespace/name>:<port>:<sha256(selected_key)>  ZSET
rl:lease:<lease_id>  String，指向额度池，带TTL
```

可通过 `REDIS_KEY_PREFIX` 修改默认 `rl:` 前缀。Redis不保存明文API Key。默认规则使用 `sha256("")`，具体Key规则使用请求Key摘要。配置 Hash 保存 periods、enabled、description 和 updated_at。Counter Service 启动后后台检查规则，缺少共享配置的独立规则会记录服务、端口和 Key 摘要，并在运行时跳过。

acquire使用Redis TIME清理过期ZSET成员后判定额度。指针TTL到期不代表ZSET成员自动消失，由下一次acquire清理。release幂等；renew同时延长指针和成员有效期，不复活已经释放或过期的租约。

### 故障放行

业务可用性优先于限流；只允许明确的超限策略拒绝业务。

| 场景 | Counter Service 结果 | 网关行为 |
| --- | --- | --- |
| 启用规则明确超限 | HTTP200，allowed=false，limit_exceeded | 按配置拒绝，默认429 |
| 无启用规则或目标不能识别 | HTTP200，allowed=true，无租约 | 转发，不续约、不释放 |
| Redis配置字段损坏 | HTTP500，invalid_config | 放行，不回退其他规则或本地限流 |
| Redis网络故障或超时 | HTTP503，redis_unavailable | 放行 |
| 调用、解析、续约、释放异常 | 内部错误或无有效结果 | 继续业务请求和响应 |

acquire的Redis连接等待、执行和重试共用500ms预算。Wasm对非200、超时、空体、非法JSON、缺少布尔allowed、未知拒绝原因和超大响应均放行；看门狗恢复暂停请求并忽略迟到拒绝。Counter Service在Redis不可用时仍能启动并提供Wasm下载。

保留ECDS独立加载、Lua透传默认配置、`fail_open: true` 和 `vm_config.nack_on_code_cache_miss: true`。插件业务配置错误记录日志并禁用限流，不阻止监听器就绪。故障放行期间不保证严格并发上限；代理进程或业务上游自身的错误按原有网关行为处理。

## 用户 token 配额扩展（拟实现）

扩展沿用同一个 Counter Service 地址。两类规则可以单独配置，也可以同时应用到一次请求。

| 操作 | 现有并发限制 | 拟新增的用户 token 配额 |
| --- | --- | --- |
| 创建、查询、删除 | `PUT/GET/DELETE /config` 按 Service、端口和可选原始 API Key 操作；PUT 无需版本头 | `PUT/GET/DELETE /token-quotas/{namespace}/{name}/{api_key_hash}`。创建用 `If-None-Match: *`，更新、停用用 `If-Match` |
| 列表 | `GET /configs` 返回 `configs` 和 `cursor`，游标为字符串 `"0"` 时结束 | `GET /token-quotas` 返回 `items` 和 `next_cursor`，游标为 `null` 时结束 |
| 执行限制 | `/acquire` 申请在途槽位，`/renew`、`/release` 操作已发租约 | `POST /token-quotas/check` 以 Envoy 选出的上游 Service 检查用户窗口余额；Observer 按同一 Service 扣减响应实际用量 |

创建或查询使用 `/token-quotas/default/service-1/<api_key_hash>`，可直接复制并发查询为该 Key 返回的 `api_key_hash`。两个 Wasm 对所选 API key 计算相同的 SHA-256 摘要，分别用于 token 检查和结算。轮换产生新摘要，新密钥使用独立规则和余额。同一 Service 的各端口和 subset 共用 token 额度。若请求重试改投其他 Service，仍按首次准入选择的 Service 入账。

例如，同一把 Key 被甲、乙使用时，两人各有自己的 token 额度；同时进行的请求仍竞争该 Key 在目标 Service 端口的并发槽，独立槽用满后可尝试共享槽。两项都启用时先查 token，明确缺头或耗尽时直接返回 400 或 429，此次请求不占并发槽。token 检查放行或发生故障后，继续执行原有并发检查；槽位用满仍按 `error_response` 拒绝，默认 429 正文为 `Concurrent request limit exceeded`。token 额度耗尽时的 429 正文为 `Token quota exceeded`，缺少用户头的 400 正文为 `Missing user-id header`。

设计中的网关开关为 `token_quota.enabled`，省略时关闭。只使用并发限制的部署可继续用原插件配置、Redis 数据和 `scripts/import-service-configs.sh`。升级时先更新 Counter Service 和结算组件，再更新插件，最后显式开启 token 检查。接口示例、错误码和用量查询见[管理 API 契约](spec/user-token-quota.md#管理-api)，新旧版本的验收场景见[实施计划](spec/plan/user-token-quota.md#并发兼容验收)。

### 启用用户 token 配额

配额沿用现有 Doris schema。Counter Service 和 Observer 使用同一个 Redis 账本前缀和 Kubernetes 集群域。给 Observer 设置 `TOKEN_QUOTA_REDIS_ADDR`，用 Secret 注入 `REDIS_PASSWORD`。两端的 `REDIS_KEY_PREFIX` 默认都是 `rl:`，`KUBERNETES_CLUSTER_DOMAIN` 默认都是 `cluster.local`。Kafka 模式的 Consumer 也配置相同的 Redis 环境变量，用于在 Doris 批次确认后补扣。补扣失败由写入端的 `metering_quota_makeup_failures_total` 计数。

只在新账本初始化完毕后，将 Redis 键 `rl:tq:v1:{tq}:state` 设为 `ready`。该键缺失或标为 `rebuilding` 时，token 准入按故障放行。部署时沿用管理网段的访问控制，仅对受信调用方开放规则管理和内部检查路径。

在限流 Wasm 配置中启用以下配置。若省略 `cluster`，沿用并发限流的 Counter Service cluster。生产启用前验证请求头阶段的 Envoy `request.time` 和 `cluster_name` 可读取。

```yaml
token_quota:
  enabled: true
  cluster: counter-service
  timeout_ms: 1000
```

### API key 请求头来源

限流与采集插件均支持 `api_key_header`。发行包显式设置：

```yaml
api_key_header:
  - x-sfe-api-key
  - Authorization
```

可改为按顺序尝试 `x-api-key`、`Authorization` 等候选；两个插件需分别配置，并保持顺序一致。最多 8 个头名，不区分大小写且不得重复。候选缺失、重复或值非法时尝试下一个。Authorization 仅接受 Bearer 并剥离前缀；其他头直接使用原值，不去空白或前缀。API key 为 1–4096 字节可见 ASCII，不含空白或逗号。

省略字段、`null` 或 `[]` 均视为客户端未传 API key：跳过 Token 配额检查，并发限流继续按现有空 Key 规则处理。字符串、空头名等非法配置沿用配置故障放行。升级自定义配置须显式补充该字段。完整契约见[采集配置](spec/gateway-collection.md#91-插件配置)。
