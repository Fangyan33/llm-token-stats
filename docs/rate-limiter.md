# 网关限流插件

[并发限流](#并发限流)控制同一 Service 端口上同时处理的 HTTP 请求数。[Token 配额限流](#token-配额限流)控制每位用户在一个时段内能用多少 Token。两人使用同一把 API Key 时，共用这把 Key 的并发槽位，各自享有完整的 Token 配额。

两个开关可以单独启用。都启用时，网关先查 Token 配额。命中 Token 规则且缺少有效用户身份或配额耗尽时，网关直接返回 400 或 429，不占并发槽。Token 检查通过或发生故障后，网关继续检查并发限制。

管理 API 由 Counter Service 提供。示例假设测试实例可通过 `http://localhost:8080` 访问。请只向受信调用方开放管理和内部检查接口。示例中的写入会覆盖同名规则，重置和删除请按需单独执行。

- 管理接口只接受 `api_key_hash`，不接收或返回明文 `api_key`。对提取出的密钥原始字节计算 SHA-256，保留大小写，不加盐、不追加换行。结果为 64 个小写十六进制字符。示例中独立规则使用 `key001` 的摘要。
- `PUT` 和 `POST` 使用 JSON 对象，请设置 `Content-Type: application/json`。请求体最多 128 KiB。`GET` 和 `DELETE` 使用 URL 查询参数。未知字段、重复键、`null`、未知或重复的查询参数均返回 400。
- 写入以最后一次成功提交为准，无需 ETag，服务不保留历史版本。时段按北京时间（UTC+08:00）计算，包含开始分钟，不含结束分钟。使用严格的 `HH:mm` 格式，起止时间须成对出现且不能相同。时段可以跨夜、相接或留空档，不能重叠。全天规则只写一项，同时省略 `start` 和 `end`。

安装、升级和回滚见[离线部署手册](offline-deployment.md#按需部署并发限流和-token-配额限流)。在仓库根目录运行 `make build-rate-limiter` 构建 Counter Service 和 Wasm，`make test-rate-limiter` 运行限流单测，`make package` 生成统一发行包。真实 Istio 验收见[限流测试清单](testing-guide.md#并发限流-e2e)。

## 并发限流

网关按实际选中的 Kubernetes Service 和端口向 Counter Service 申请租约。每个在途 HTTP 请求占一个槽位，长请求定期续约，请求结束后释放。

有独立规则的 API Key 优先使用独立池，满了再借用共享池。请求没有有效 Key，或独立规则不存在、已禁用、未到生效时段时，直接申请共享槽。只要有适用的规则生效，且所有可用池都已满，网关就按 `error_response` 拒绝请求。没有生效规则时直接放行。

Counter Service 按收到申请的时间选择时段。修改配置或切换时段只影响新申请，已有请求仍在原池续约和释放。详见[Service 端口并发限流规格](spec/service-concurrency-pools.md)。

### 并发管理 API

`service`、`port` 和 `api_key_hash` 共同标识一个池。除列表外，每次调用都要提供这三个字段。

| 字段 | 填写方式 |
| --- | --- |
| `service` | 小写字符串 `namespace/name`，例如 `ai/inference` |
| `port` | 1 到 65535 的整数，取 Service 的 `spec.ports[].port`。例如 `port: 80` 转发到 `targetPort: 8000` 时填 80 |
| `api_key_hash` | 独立池填具体 Key 的摘要。共享池必须显式填空字符串的 SHA-256 摘要，不能留空 |

#### PUT /conn-quota 创建或更新规则

先建同一端口的共享规则，再建独立规则。只想使用独立池时，把共享规则的 `enabled` 设为 `false`。即使禁用，也要提交完整的上限配置。

| 写入字段 | 约束 |
| --- | --- |
| `enabled` | 必填布尔值，控制该池是否生效 |
| `periods` | 省略、传 `[]` 或 `null` 均表示未配置时段，此时必须填写顶层 `max_concurrent`。非空数组中每项必填非负整数 `max_concurrent`，可指定 `start` 和 `end`。上限为 0 时，该池在生效时段不提供槽位 |
| 顶层 `max_concurrent` | 全天上限的简写，与非空 `periods` 二选一 |
| `description` | 可选字符串。更新时省略保留原说明，传空字符串清除说明 |

下面给 `ai/inference` 的 8000 端口配置全天 20 个共享槽，另给 `key001` 每天 09:00 到 18:00 分配 10 个独立槽。这段时间内，这把 Key 的第 11 个并发请求会尝试借用共享槽，18:00 起新请求直接使用共享池。

```bash
curl --fail-with-body -X PUT http://localhost:8080/conn-quota \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key_hash":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","periods":[{"max_concurrent":20}],"enabled":true}'

curl --fail-with-body -X PUT http://localhost:8080/conn-quota \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","periods":[{"start":"09:00","end":"18:00","max_concurrent":10}],"enabled":true}'
```

每次成功写入返回 `200 {"status":"ok"}`。参数校验失败时保留原配置。

批量导入时，把多个写入对象放在 `rules.json` 数组中。脚本先导入共享规则，再导入独立规则，遇到错误立即退出。

```bash
scripts/import-service-configs.sh -f rules.json -u http://localhost:8080
```

#### GET /conn-quota 查询单条规则

```bash
curl --get http://localhost:8080/conn-quota \
  --data-urlencode 'service=ai/inference' --data-urlencode 'port=8000' \
  --data-urlencode 'api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a'
```

成功返回 200。即使写入时使用全天简写，查询也统一返回 `periods`。`updated_at` 是只读的 Unix 时间戳，单位为秒。没有说明时省略 `description`。

```json
{
  "service": "ai/inference",
  "port": 8000,
  "api_key_hash": "e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a",
  "periods": [{"start": "09:00", "end": "18:00", "max_concurrent": 10}],
  "enabled": true,
  "updated_at": 1796832000
}
```

#### GET /conn-quotas 分页列出规则

```bash
curl 'http://localhost:8080/conn-quotas?cursor=0&limit=100'
```

仅接受可选的 `cursor` 和 `limit`，默认分别为 `0` 和 `100`。`limit` 是正整数，提示 Redis 每次扫描的数量，实际返回条数可能不同。成功返回 200，`configs` 是规则对象数组，`cursor` 是下一页的游标字符串。即使 `configs` 为空，也要把游标传给下一次查询，直到返回 `"0"`。扫描期间若有修改，可按服务、端口和摘要去重。

#### POST /conn-quota/usage 查询槽位占用

借来的槽位计入共享池。要了解某把 Key 的独立池是否已满、共享池还能否接收请求，需要分别查询两个池。

```bash
curl --fail-with-body -X POST http://localhost:8080/conn-quota/usage \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a"}'

curl --fail-with-body -X POST http://localhost:8080/conn-quota/usage \
  -H 'Content-Type: application/json' \
  -d '{"service":"ai/inference","port":8000,"api_key_hash":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}'
```

例如，独立池在生效时段内占了 7 个槽，接口返回 200。

```json
{"active":true,"max_concurrent":10,"current_count":7,"remaining":3}
```

`active` 表示规则当前是否生效，`max_concurrent` 是当前上限，`remaining` 是剩余槽位数。`current_count` 只统计该池未过期的租约。降额后占用可以超过 `max_concurrent`，此时 `remaining` 为 0。规则不存在、已禁用或当前处于时段外时，接口仍返回 200 和实际占用，`active` 为 `false`，`max_concurrent` 和 `remaining` 均为 `null`。查询不会改变租约。

#### DELETE /conn-quota 删除规则

```bash
curl -X DELETE 'http://localhost:8080/conn-quota?service=ai/inference&port=8000&api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a'
```

成功返回 `200 {"status":"deleted"}`。删除共享规则前，须先删除同一端口的所有独立规则，包括已禁用的规则。

#### 并发管理接口错误

错误正文为 JSON，例如 `{"error":"config not found"}`。

| HTTP 状态码 | 原因 |
| --- | --- |
| 400 | 参数或请求体不合法，或写入独立规则前未配置同端口的共享规则 |
| 404 | 查询的单条规则不存在 |
| 405 | 请求方法不支持 |
| 409 | 删除共享规则时，同端口仍有独立规则 |
| 500 | 读写、删除或列出规则时存储操作失败 |
| 503 | 无法查询槽位占用 |

升级时需重新配置规则。旧 `/config`、`/configs` 和明文 Key 管理格式已停用，旧规则不会自动迁移到 `rl:conn:v2:`。

### 插件配置

限流 Wasm 读取 `deploy/rate-limiter/rate-limiter-envoyfilter.yaml` 中的内嵌配置，独立的示例文件不会自动生效。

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

限流和采集分别配置 `accepted_request_hosts`。网关用 `:authority` 匹配精确 DNS 域名、各级子域通配符（如 `*.example.org`）或 `*`。子域通配不含根域。匹配时忽略大小写、末尾点和合法端口，名单中的域名不能带端口。名单为空、未命中、请求使用 IP 或无效域名时直接转发。非法名单会禁用限流并记录配置错误。

升级时删除旧 `domains` 字段，将域名列表写入新字段。要继续匹配所有 DNS 域名，请显式配置 `accepted_request_hosts: ["*"]`。

`cluster` 指向 Counter Service 的 Envoy cluster。`timeout_ms` 控制异步 HTTP 等待时间，未设置或超过 5000 毫秒时按 5000 毫秒处理。独立看门狗的检查间隔最长为 100 毫秒，恢复请求依赖 Envoy 事件循环正常运行。`lease_ttl_ms` 必须为正数，默认 30000 毫秒。插件每隔 TTL 的三分之一续约一次，长请求可以持续超过一个 TTL。

### API Key 请求头来源

限流和采集插件分别配置 `api_key_header`，候选顺序要一致。发行包使用以下顺序。

```yaml
api_key_header:
  - x-sfe-api-key
  - Authorization
```

可按需换成 `x-api-key`、`Authorization` 等候选，最多 8 个头名，忽略大小写后不能重复。候选缺失、重复或值非法时尝试下一个。`Authorization` 仅接受 Bearer 并剥离前缀，其他头直接使用原值，不去空白或前缀。API Key 必须为 1 到 4096 字节的可见 ASCII，不含空白或逗号。

省略字段、传 `null` 或 `[]` 时，网关按未提供 Key 处理，跳过 Token 配额检查，并发限流只尝试共享池。字符串、空头名等非法配置触发故障放行。升级自定义配置时须显式补充该字段。详见[采集配置](spec/gateway-collection.md#91-插件配置)。

### 服务识别与租约

VirtualService 的 `destination.host` 可以使用短名或 FQDN。短名的命名空间由 VirtualService 自身决定。例如在 `ai` 命名空间配置 `host: inference`，Istio 会解析为 `inference.ai.svc.cluster.local`，Counter Service 据此识别出 `ai/inference`。

Counter Service 只识别 `outbound|port|subset|service.namespace.svc.<集群域>`。`KUBERNETES_CLUSTER_DOMAIN` 默认是 `cluster.local`。非 Kubernetes 目标或无法识别的目标直接放行，不访问 Redis，也不分配租约。

网关在运行时调用 `POST /acquire`，请求体示例如下。

```json
{
  "upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
  "api_key": "key001",
  "ttl_ms": 30000
}
```

`upstream_cluster` 长度为 1 到 1024 字节，`ttl_ms` 为正整数。Wasm 读取不到目标、目标为空或过长时直接放行。Counter Service 从 cluster 解析服务和端口，请求不能用 `service` 或 `port` 覆盖解析结果。

成功占用槽位时返回 `allowed=true`、`lease_id`、`max_concurrent` 和 `current_count`。`POST /renew` 接收 `lease_id` 和 `ttl_ms`，`POST /release` 接收 `lease_id` 和可选的 `api_key`。两者都通过租约指针定位原池。

```text
rl:conn:v2:service:config:<namespace/name>:<port>:<sha256(api_key)>  Hash
rl:conn:v2:service:leases:<namespace/name>:<port>:<sha256(selected_key)>  ZSET
rl:conn:v2:lease:<lease_id>  String，指向额度池，带TTL
```

`REDIS_KEY_PREFIX` 可以修改默认的 `rl:` 前缀。Redis 不保存明文 API Key。配置 Hash 保存 `periods`、`enabled`、`description` 和 `updated_at`。Counter Service 启动后在后台检查规则，发现独立规则缺少共享配置时，记录服务、端口和 Key 摘要，运行时跳过该规则。

申请租约时，Counter Service 按 Redis TIME 清理过期的 ZSET 成员，再判断是否有空位。指针过期后，ZSET 成员要等下次申请才会清理。重复释放同一租约不会重复扣减占用。续约同时延长指针和成员的有效期，已释放或过期的租约不能续约。

### 故障放行

| 场景 | Counter Service 结果 | 网关行为 |
| --- | --- | --- |
| 生效的池已满 | HTTP 200，`allowed=false` 且 `reason=limit_exceeded` | 按配置拒绝，默认返回 429 和 `Concurrent request limit exceeded` |
| 无生效规则或目标无法识别 | HTTP 200，`{"allowed":true}` | 转发，无需续约或释放 |
| Redis 配置字段损坏 | HTTP 500，`invalid_config` | 放行，不回退到其他规则或本地限流 |
| Redis 网络故障或超时 | HTTP 503，`redis_unavailable` | 放行 |
| 调用、解析、续约或释放异常 | 内部错误或无有效结果 | 继续转发请求和响应 |

申请租约时，Redis 连接等待、执行和重试共用 500 毫秒。Wasm 收到非 200、空体、非法 JSON、缺少布尔值 `allowed`、未知拒绝原因或超大响应时放行。超时后看门狗恢复暂停的请求，插件忽略迟到的拒绝。Redis 不可用时，Counter Service 仍能启动并提供 Wasm 下载。

部署时保留 ECDS 独立加载、Lua 透传默认配置、`fail_open: true` 和 `vm_config.nack_on_code_cache_miss: true`。业务配置出错时插件记录日志并禁用限流，监听器仍可就绪。故障放行期间无法保证严格的并发上限。代理进程或业务上游自身的错误按原有网关行为处理。

## Token 配额限流

规则按 Service 和 API Key 配置，每个用户在每个时段单独计数。同一 Service 的所有入口域名、端口和 subset 共用配额。更换 Key 或 Service 后单独计数。轮换密钥前要为新摘要创建规则。

网关只查已入账的用量，不预扣。假设每人每天有 100 万 Token，`alice` 已用 99 万，又有一个请求实际用了 2 万。入账后她的累计用量是 101 万，当天的下一次请求会被拒绝。已经开始的流继续转发，同一把 Key 下其他用户的额度不受影响。

### Token 配额管理 API

除列表外，每次调用都要提供小写的 `service`（`namespace/name`）和非空 Key 的 `api_key_hash`。接口不接受 `port`、空字符串或 `SHA256("")` 共享摘要。完整契约见[管理 API](spec/user-token-quota.md#管理-api)。

#### PUT /token-quota 创建或更新规则

为 `default/vllm-mock` 上使用示例 Key 的每位用户设置每天 100 万 Token 的额度。

```bash
curl --fail-with-body -X PUT http://localhost:8080/token-quota \
  -H 'Content-Type: application/json' \
  -d '{"service":"default/vllm-mock","api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","enabled":true,"periods":[{"max_tokens":1000000}]}'
```

| 写入字段 | 约束 |
| --- | --- |
| `enabled` | 必填布尔值。禁用后暂停检查和扣减，保留累计值 |
| `periods` | 必填数组，含 1 到 1440 项。每项可指定 `start` 和 `end`，服务按开始分钟排序 |
| `periods[].max_tokens` | 每项必填，整数范围为 0 到 9223372036854775807。0 表示该时段没有可用额度。客户端需保留整数精度 |

成功返回 `200 {"status":"ok"}`，规则立即生效。只改上限会保留已用量，重新启用也会沿用原累计值。改动时段后，按新窗口的起点查找累计值。

例如，要分别设置白天和夜间的额度，可把写入请求中的 `periods` 换成下面的数组。凌晨的请求计入前一天 18:00 开始的窗口。

```json
[
  {"start":"09:00","end":"18:00","max_tokens":100000},
  {"start":"18:00","end":"09:00","max_tokens":200000}
]
```

#### GET /token-quota 查询单条规则

```bash
curl --fail-with-body --get http://localhost:8080/token-quota \
  --data-urlencode 'service=default/vllm-mock' \
  --data-urlencode 'api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a'
```

禁用的规则也能查到。全天规则查询成功返回 200，正文如下。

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

#### GET /token-quotas 分页列出规则

```bash
curl --fail-with-body 'http://localhost:8080/token-quotas?cursor=0&limit=100'
```

只接受可选的 `cursor`（默认 `0`）和 `limit`（默认 `100`，正整数）。成功返回 200，例如 `{"configs":[],"cursor":"0"}`。`configs` 中每项的格式与单条查询相同。`limit` 只提示 Redis 扫描数量。即使本页为空，也要用返回的 `cursor` 继续查询，直到游标为字符串 `"0"`。扫描期间若有修改，可按服务和摘要去重。

#### POST /token-quota/usage 查询用户当前用量

`user_id` 必填，长度为 1 到 512 字节，区分大小写。请使用网关从请求头提取的原值。

```bash
curl --fail-with-body -X POST http://localhost:8080/token-quota/usage \
  -H 'Content-Type: application/json' \
  -d '{"service":"default/vllm-mock","api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","user_id":"alice"}'
```

命中当前时段时返回 200。例如用户 `alice` 已用 9 万 Token，还剩 91 万。

```json
{
  "matched": true,
  "window_start_ms": 1796832000000,
  "window_end_ms": 1796918400000,
  "max_tokens": 1000000,
  "used_tokens": 90000,
  "remaining_tokens": 910000
}
```

`window_start_ms` 和 `window_end_ms` 是窗口起止的 Unix 毫秒时间戳。`used_tokens` 可以超过 `max_tokens`，`remaining_tokens` 最低为 0。规则已禁用或当前处于空档时返回 `200 {"matched":false}`，规则不存在时返回 404。

#### POST /token-quota/reset 重置累计用量

只清除 `alice` 在这条规则下所有窗口的累计用量时，传入与用量查询相同的 `user_id`。

```bash
curl --fail-with-body -X POST http://localhost:8080/token-quota/reset \
  -H 'Content-Type: application/json' \
  -d '{"service":"default/vllm-mock","api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","user_id":"alice"}'
```

省略 `user_id` 会清除这条规则下**所有用户、所有窗口**的累计用量。空字符串和 `null` 都会返回 400。

```bash
curl --fail-with-body -X POST http://localhost:8080/token-quota/reset \
  -H 'Content-Type: application/json' \
  -d '{"service":"default/vllm-mock","api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a"}'
```

两种操作成功均返回 `200 {"status":"ok"}`。重置保留规则、扣减去重记录和 Doris 统计。统计事件重放不影响额度。重置前发出的请求仍可能在重置后由 Observer 实时扣减。重置与扣减同时发生时，以 Redis 实际执行顺序为准。

#### DELETE /token-quota 删除规则

```bash
curl --fail-with-body -X DELETE 'http://localhost:8080/token-quota?service=default/vllm-mock&api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a'
```

成功返回 `200 {"status":"deleted"}`。删除同时清除该规则下全部用户的累计用量，重建后从零开始。需要保留用量时，请用 `PUT` 提交完整规则并设置 `enabled: false`。

#### Token 管理接口错误

错误正文为 JSON，例如 `{"error":"rule not found"}`。

| HTTP 状态码 | 原因 |
| --- | --- |
| 400 | 参数、时段或请求体不合法，例如传入端口或空 Key 摘要 |
| 404 | 查询、删除、查用量或重置时，指定规则不存在 |
| 405 | 请求方法不支持 |
| 415 | 写入、查用量或重置时未使用 `application/json` |
| 503 | Redis 不可用或无法读取配额数据 |

### 启用用户 Token 配额

`token_quota.enabled` 默认关闭。升级时先更新 Counter Service 和结算组件，再更新网关插件，最后显式开启 Token 检查。并发调用协议保持不变，管理脚本须使用新路径和摘要字段。旧账本数据不会迁移到 `rl:tq:v2:{tq}:`。

沿用现有 Doris schema。给 Observer 设置 `TOKEN_QUOTA_REDIS_ADDR`，通过 Secret 注入 `REDIS_PASSWORD`。Counter Service 和 Observer 应连接同一 Redis，使用相同的 `REDIS_KEY_PREFIX`（默认 `rl:`）和 `KUBERNETES_CLUSTER_DOMAIN`（默认 `cluster.local`）。Kafka Consumer 无需 Redis 配置。Observer 通过 `metering_quota_realtime_queue_dropped_total` 记录队列丢弃，通过 `metering_quota_realtime_debit_failures_total` 记录结算失败。

空 Redis 可直接创建规则。旧的账本就绪标记会被忽略，无需删除。

在限流 Wasm 中加入以下配置。省略 `cluster` 时沿用并发限流的 Counter Service cluster。生产启用前，确认网关在请求头阶段能读取 Envoy 的 `request.time` 和 `cluster_name`。

```yaml
token_quota:
  enabled: true
  cluster: counter-service
  timeout_ms: 1000
```

### 用户身份请求头来源

限流和采集 Wasm 的 [API Key 请求头](#api-key-请求头来源)及 `user_id_header` 候选和顺序都要一致，以便准入、采集和扣减使用同一身份。发行包在两个插件的顶层都设置了以下字段。

```yaml
user_id_header:
  - x-sfe-user-id
```

可依次配置 `x-sfe-user-id`、`user-id` 等候选。省略时默认使用 `["user-id"]`，`[]` 表示不提取。最多 8 个头名，忽略大小写后不得重复。敏感头、`null` 和非字符串数组均属非法配置，插件会禁用相应功能并透传请求。

网关按顺序选择第一个只出现一次且值有效的候选，保留原值。值必须为合法 UTF-8，最多 512 字节，不能为空或全为空白，除 Tab 外不能包含控制字符。

### 网关检查与结算

限流 Wasm 调用内部接口 `POST /token-quotas/check`。只有 Counter Service 在期限内返回有效的 HTTP 200 拒绝决策时，网关才会因 Token 规则拒绝业务请求。

| 场景 | 网关行为 |
| --- | --- |
| 命中规则但没有有效用户头，即使上限为 0 | 返回 400，正文为 `Missing user-id header` |
| 命中规则且用户已用量达到或超过上限 | 返回 429，正文为 `Token quota exceeded`。`Retry-After` 为距窗口结束的秒数，向上取整，至少 1 秒 |
| 无有效 Key、目标无法识别、未命中规则或有余额 | 继续执行并发检查 |
| 宿主读取异常、依赖故障、超时、非 200 或无效决策 | 跳过本次 Token 检查，继续执行并发检查 |

Observer 按模型服务上报的输入和输出 Token 之和结算，两项都必须有效，0 有效。缺项或用量冲突时跳过扣减，请求估算值不参与结算。实时结算使用最新规则，按原请求开始时间定位窗口。规则不存在、已禁用或没有覆盖请求开始时间时不扣。Redis 按观察 ID 去重。Doris 入库和历史事件重放不会触发结算，实时扣减失败可能导致已用额度偏低。

更多细节见[结算与恢复](spec/user-token-quota.md#结算与恢复)和[双策略验收场景](spec/plan/user-token-quota.md#并发兼容验收)。
