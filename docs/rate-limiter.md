# 并发限流

并发限流按网关实际选中的 Kubernetes Service 和端口计算。每个获准占用并发额度的请求都会取得一份租约。限流 Wasm 向 Counter Service 申请租约，长请求会定期续约，请求结束后释放。Redis 保存规则和租约。

只有 Counter Service 返回 HTTP 200、`allowed=false` 且原因为 `limit_exceeded` 时，插件才按策略拒绝请求（默认 429）。依赖超时、响应无效或插件故障时，网关应继续转发业务请求。

规则和时间窗口见[Service 端口并发限流规格](spec/service-concurrency-pools.md)。安装、升级和回滚见[离线包部署手册](offline-deployment.md#按需部署并发限流和-token-配额限流)。

在仓库根目录执行 `make build-rate-limiter` 构建 Counter Service 和 Wasm，执行 `make test-rate-limiter` 运行限流单测，执行 `make package` 生成统一发行包。

真实 Istio 验收见[限流测试清单](collection-testing.md#并发限流-e2e)。

Counter Service 提供并发规则、租约以及按用户的 token 配额管理。两套管理接口统一使用摘要字段，接口和升级方式见[用户 token 配额](#用户-token-配额)。

## 插件配置

插件读取 `deploy/rate-limiter/rate-limiter-envoyfilter.yaml` 中的内嵌配置。只修改独立示例文件不会生效。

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

限流和采集各自配置 `accepted_request_hosts`。网关使用 `:authority` 匹配精确 DNS 域名、各级子域通配符（如 `*.example.org`）或 `*`。子域通配不包含根域。

请求域名忽略大小写、末尾点及合法端口，名单中的域名不能带端口。空名单、未命中、IP 或无效域名直接转发。非法名单会禁用限流并记录配置错误。

升级时删除旧 `domains` 字段，将域名列表写入新字段。旧部署省略名单或使用空名单时，如需继续对所有 DNS 域名限流，请显式配置 `accepted_request_hosts: ["*"]`。

`cluster` 指向 Counter Service 的 Envoy cluster，与业务上游的 cluster 不同。`timeout_ms` 控制异步 HTTP 等待，未设置或超过5000ms时使用5000ms；独立看门狗最多每100ms检查一次，恢复仍依赖 Envoy 事件循环正常运行。

`lease_ttl_ms` 默认30000ms且必须为正数；续约间隔为TTL的三分之一。TTL是异常回收窗口，不是业务请求的最长时长。

### 服务身份和规则

额度配置只接受 `namespace/name`，例如 `ai/inference`。`port` 必须填写 Service 的 `spec.ports[].port`，不填写 Pod 的 targetPort。例如 `port: 80 → targetPort: 8000`，额度配置应使用80。

VirtualService 的 `destination.host` 可以使用短名或 FQDN。位于 `ai` 命名空间的 VirtualService 使用 `host: inference` 时，Istio 会解析为 `inference.ai.svc.cluster.local`；Counter Service 将对应 outbound cluster 转为 `ai/inference`。

短名称的命名空间由 VirtualService 自身决定。

Counter Service 的 `KUBERNETES_CLUSTER_DOMAIN` 默认 `cluster.local`，可配置其他集群域。仅识别 `outbound|port|subset|service.namespace.svc.<集群域>`；非 Kubernetes 目标或不能识别的目标正常放行，不访问 Redis、不分配租约。

并发按在途 HTTP 请求计数。同一服务端口下，具体 API Key 优先使用自己的独立槽，用满后再申请空 Key 规则定义的共享槽。未携带 Key、所有 API key 候选无效、独立规则未配置、已禁用或处于窗口外的请求，直接申请共享槽。

至少有一条规则生效且没有可用槽位时，Counter Service 返回策略拒绝。独立规则和共享规则均未生效时，请求直接放行。规则按请求到达 Counter Service 时的东八区时间生效。配置变更和时段切换影响后续申请，已有请求继续在原池续约和释放。

### 配置管理 API

两套管理接口统一接收 `api_key_hash`，不接受明文 `api_key`。并发身份是 `service + port + api_key_hash`；token 不包含端口。均不要求 ETag，也不保存规则历史版本。

先写共享规则，再写同端口的独立规则。共享规则必须显式传空字符串的 SHA-256 摘要：

```bash
curl --fail-with-body -X PUT http://localhost:8080/conn-quota \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key_hash":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","periods":[{"max_concurrent":20}],"enabled":true}'

curl --fail-with-body -X PUT http://localhost:8080/conn-quota \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","periods":[{"start":"09:00","end":"18:00","max_concurrent":10}],"enabled":true}'
```

- `service` 必须是小写 `namespace/name`，`port` 为 1–65535 的整数，`api_key_hash` 为 64 位小写十六进制，`enabled` 必填布尔值。
- `periods` 和顶层全天简写 `max_concurrent` 二选一，上限为非负整数，0 表示活动窗口没有可用槽。时段用东八区严格 `HH:mm`，支持跨夜及空档，拒绝重叠、半个端点、空数组和起止相同。
- 写入独立规则前须有同端口共享配置；共享配置可禁用。独立规则存在时删除共享配置返回 409。
- `description` 省略保留，空字符串清除。未知字段、null、重复键及未知 query 返回 400。写入失败保留已有配置。

查询与删除使用相同身份参数：

```bash
curl --get http://localhost:8080/conn-quota \
  --data-urlencode 'service=ai/inference' --data-urlencode 'port=8000' \
  --data-urlencode 'api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a'
curl -X DELETE 'http://localhost:8080/conn-quota?service=ai/inference&port=8000&api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a'
curl 'http://localhost:8080/conn-quotas?cursor=0&limit=100'
```

写入成功返回 `200 {"status":"ok"}`，删除返回 `200 {"status":"deleted"}`。GET 返回 service、port、api_key_hash、periods、enabled、可选 description 和 updated_at；没有明文 Key，updated_at 仅供读取。GET 不存在返回 404。

列表返回 configs/cursor，即使本页为空也继续到字符串 `"0"`。

`POST /conn-quota/usage` 接收 `{service,port,api_key_hash}`，返回 `active`、`max_concurrent`、`current_count`、`remaining`。

只统计所选池的未到期租约；具体 Key 回退共享池后计入共享池，须另查空 Key 摘要。非活动或不存在的规则仍返回真实占用，上限和剩余为 null。查询不改变租约。

批量导入使用新格式 JSON 数组，脚本先导入共享摘要，再导入独立摘要。失败立即退出：

```bash
scripts/import-service-configs.sh -f rules.json -u http://localhost:8080
```

本次不兼容旧 `/config`、`/configs`、明文 Key 管理格式及旧规则数据，须重新配置。完整契约见[并发规格](spec/service-concurrency-pools.md)。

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

成功占用额度返回 `allowed=true`、`lease_id`、`max_concurrent` 和 `current_count`；没有匹配规则或目标不能识别时只返回 `{"allowed":true}`。

明确超限返回 HTTP 200、`allowed=false`、`reason=limit_exceeded`。POST `/renew` 接收 `lease_id`、`ttl_ms`，POST `/release` 接收 `lease_id` 和可选 `api_key`；释放与续约均通过租约指针定位额度池。

```text
rl:conn:v2:service:config:<namespace/name>:<port>:<sha256(api_key)>  Hash
rl:conn:v2:service:leases:<namespace/name>:<port>:<sha256(selected_key)>  ZSET
rl:conn:v2:lease:<lease_id>  String，指向额度池，带TTL
```

默认的 Redis 键前缀为 `rl:`，可通过 `REDIS_KEY_PREFIX` 修改。Redis 不保存明文 API Key。共享规则使用空字符串的摘要 `sha256("")`，独立规则使用对应 API Key 的摘要。

配置 Hash 保存 periods、enabled、description 和 updated_at。Counter Service 启动后后台检查规则，缺少共享配置的独立规则会记录服务、端口和 Key 摘要，并在运行时跳过。

申请租约时，`acquire` 使用 Redis TIME 获取时间，先清除 ZSET 中的过期成员，再判断是否还有可用额度。租约指针到期后，对应成员会留在 ZSET 中，直到下一次申请时清理。

重复调用 `release` 不会重复释放额度。`renew` 同时延长指针和成员的有效期，已释放或过期的租约不能续期。

### 故障放行

业务可用性优先于限流；只允许明确的超限策略拒绝业务。

| 场景 | Counter Service 结果 | 网关行为 |
| --- | --- | --- |
| 启用规则明确超限 | HTTP 200，allowed=false，limit_exceeded | 按配置拒绝，默认 429 |
| 无启用规则或目标不能识别 | HTTP 200，allowed=true，无租约 | 转发，不续约、不释放 |
| Redis 配置字段损坏 | HTTP 500，invalid_config | 放行，不回退其他规则或本地限流 |
| Redis 网络故障或超时 | HTTP 503，redis_unavailable | 放行 |
| 调用、解析、续约、释放异常 | 内部错误或无有效结果 | 继续业务请求和响应 |

`acquire` 等待 Redis 连接、执行和重试共用 500 ms。即使 Redis 不可用，Counter Service 仍可启动并提供 Wasm 下载。

Wasm 收到非 200 响应、空响应体、无效 JSON 或过大的响应时会放行。缺少布尔字段 `allowed` 或无法识别拒绝原因时也会放行。调用超时后，独立的超时保护会恢复暂停的请求，并忽略迟到的拒绝结果。

插件通过 ECDS 独立加载，默认使用 Lua 透传配置，并保留 `fail_open: true` 和 `vm_config.nack_on_code_cache_miss: true`。业务配置有误时，插件记录日志并停用限流，监听器仍可就绪。

故障放行期间，并发数可能超过配置上限。代理进程或业务上游自身发生的错误仍由网关按原有方式处理。

## 用户 token 配额

两类规则共用 Counter Service 地址，分别配置、独立计数。

| 操作 | 并发限制 | 用户 token 配额 |
| --- | --- | --- |
| 创建、查询、删除 | `PUT/GET/DELETE /conn-quota` | `PUT/GET/DELETE /token-quota` |
| 列表 | `GET /conn-quotas` | `GET /token-quotas` |
| 用量查询 | `POST /conn-quota/usage` | `POST /token-quota/usage` |
| 用量重置 | 无 | `POST /token-quota/reset` |
| 网关运行时 | `/acquire`、`/renew`、`/release` | `POST /token-quotas/check` |

Token 写入示例：

```json
{
  "service": "default/vllm-mock",
  "api_key_hash": "e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a",
  "enabled": true,
  "periods": [
    {
      "max_tokens": 1000000
    }
  ]
}
```

Token 禁止缺失、空摘要和 SHA256("")，不接受 port；同一 Service 的所有端口、subset 共用 token 配额。GET/DELETE 用 query 传 service、api_key_hash。

usage 必填这两个身份字段及 user_id；reset 可选 user_id，省略清全部用户，否则清指定用户的所有窗口累计值。

修改立即生效，调额保留累计，修改时段按新自然窗口起点取累计。结算使用最新规则与原请求开始时间，禁用或无规则时不扣。禁用保留累计，重新启用继续使用；删除清规则及累计，重建从零开始。重置只清累计，保留配置和去重；未入账的迟到请求继续扣，已入账事件不会因补扣重复加回。

例如，同一把 Key 被甲、乙使用时，两人各有自己的 token 额度；同时进行的请求仍竞争该 Key 在目标 Service 端口的并发槽，独立槽用满后可尝试共享槽。

两项都启用时先查 token，明确缺头或耗尽时直接返回 400 或 429，此次请求不占并发槽。token 检查放行或发生故障后，继续执行原有并发检查；槽位用满仍按 `error_response` 拒绝，默认 429 正文为 `Concurrent request limit exceeded`。

token 额度耗尽时的 429 正文为 `Token quota exceeded`，缺少用户头的 400 正文为 `Missing user-id header`。

网关开关为 `token_quota.enabled`，省略时关闭。网关可继续使用原并发调用协议；管理脚本须使用新路由及摘要字段。旧规则和累计数据不迁移，新并发布局为 `rl:conn:v2:`，token 账本为 `rl:tq:v2:{tq}:`。

升级时先更新 Counter Service 和结算组件，再更新插件，最后显式开启 token 检查。接口示例、错误码和用量查询见[管理 API 契约](spec/user-token-quota.md#管理-api)，双策略的验收场景见[实施计划](spec/plan/user-token-quota.md#并发兼容验收)。

### 启用用户 token 配额

配额沿用现有 Doris schema。Counter Service 和 Observer 使用同一个 Redis 账本前缀和 Kubernetes 集群域。给 Observer 设置 `TOKEN_QUOTA_REDIS_ADDR`，用 Secret 注入 `REDIS_PASSWORD`。

两端的 `REDIS_KEY_PREFIX` 默认都是 `rl:`，`KUBERNETES_CLUSTER_DOMAIN` 默认都是 `cluster.local`。Kafka 模式的 Consumer 也配置相同的 Redis 环境变量，用于在 Doris 批次确认后补扣。

补扣失败由写入端的 `metering_quota_makeup_failures_total` 计数。

只在新账本初始化完毕后，将 Redis 键 `rl:tq:v2:{tq}:state` 设为 `ready`。该键缺失或标为 `rebuilding` 时，token 准入按故障放行。部署时沿用管理网段的访问控制，仅对受信调用方开放规则管理和内部检查路径。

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

可改为按顺序尝试 `x-api-key`、`Authorization` 等候选；两个插件需分别配置，并保持顺序一致。最多 8 个头名，不区分大小写且不得重复。候选缺失、重复或值非法时尝试下一个。

Authorization 仅接受 Bearer 并剥离前缀；其他头直接使用原值，不去空白或前缀。API key 为 1–4096 字节可见 ASCII，不含空白或逗号。

省略字段、`null` 或 `[]` 均视为客户端未传 API key：跳过 Token 配额检查，并发限流继续按现有空 Key 规则处理。字符串、空头名等非法配置沿用配置故障放行。升级自定义配置须显式补充该字段。完整契约见[采集配置](spec/gateway-collection.md#91-插件配置)。

### 用户身份请求头来源

限流和采集 Wasm 顶层均支持 `user_id_header`，发行包两端显式设置：

```yaml
user_id_header:
  - x-sfe-user-id
```

可配置多个候选，例如依次填写 `x-sfe-user-id`、`user-id`，两个插件必须保持候选及顺序一致，以保证准入检查、采集元数据和实际扣费使用同一用户。省略默认 `["user-id"]`，`[]` 不提取；最多 8 个头名，不区分大小写且不得重复，禁止敏感头，`null` 和非字符串数组非法。

按顺序选择首个恰好出现一次的有效值：非空、非纯空白、合法 UTF-8、最多 512 字节、不含除 Tab 外的控制字符，保留原值。无有效值时，命中 Token 配额规则返回 400；未命中规则仍放行。

宿主读取异常跳过 Token 检查，并发限流继续；非法配置禁用插件功能并透传。
