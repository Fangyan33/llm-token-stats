# API Key 认证与服务授权

独立 Envoy 已实现认证 Wasm 和测试模拟器。认证默认关闭，启用后若未指定外部地址，默认在同 Pod 启动模拟器，支持外部服务，Istio 可单独渲染认证过滤器并连接已有 Auth Service。管理 API 和 Redis 仍为设计。开发步骤见[实现计划](plan/api-key-auth.md)。

本规格取代早期平台方案中的独立凭证管理与 `ext_authz` 接入设想。认证 Wasm 直接调用 Auth Service，无需配置 Istio CUSTOM 或修改 MeshConfig。已有部署的其他过滤器和本地合成 fixture 不由本设计移除。

## 1. 访问边界

独立 Envoy 使用推理池入口 **Service** 标识授权目标。每个池的入口端口固定且已知，外部 Auth Service 可据此关联管理接口中的服务端口配置。下表中的同名多端口场景仅适用于支持端口区分的设计。同一个 Key 能访问多个服务，同一个服务也能授权给多个 Key。每一对服务端口与 Key 都有独立的用户范围。

| 服务 | 端口 | 认证 | Key A | Key B |
| --- | ---: | --- | --- | --- |
| ai/deepseek | 8080 | 开启 | 仅 user01、user02 | 任意用户，可缺省 |
| ai/qwen | 8080 | 开启 | 仅 user03 | 未授权 |
| ai/qwen | 9090 | 关闭 | 放行 | 放行 |

例如 Key A 携带 user01 访问第一个服务时通过，访问第二个服务时收到 403。开启认证且没有任何授权的服务拒绝所有非豁免请求。服务未配置或关闭认证时跳过检查。

```text
客户端 → Istio Gateway → 认证 Wasm → 采集 Wasm → 限流 Wasm → 模型服务
                          │              │            │
                     Auth Service     Observer    Counter Service
                          └──────── 共享 Redis ────────┘
```

- 认证、采集、限流可单独部署或任意组合。认证拒绝在网关结束，不触发用量采集、Token 检查、并发租约或模型调用。启用[拒绝事件](gateway-collection.md#网关本地拒绝事件)后，Auth 单独上报拒绝结果。认证通过、豁免或故障放行后，后续插件按各自规则运行，仍可能拒绝请求。
- 认证覆盖所选网关上的全部 HTTP 方法和路径，不受采集、限流的 Host 白名单约束。认证插件不读写正文，在独立 Envoy Chart 中预先写入调度头，排队开启时供 EPP 使用，原始凭证可能到达模型服务。经过其他入口或直连模型的请求不在其保护范围内。
- Key 的创建、轮换、吊销、有效期由外部系统负责。网关根据持有的密钥摘要和授权关系判定访问权，不查询独立 Key 表。外部吊销后必须同步撤销授权。采集的[归属查询](identity-lookup.md)不参与准入。
- 信任调用方声明的 User ID。持有 Key 的人可以声明其他用户身份，白名单无法证明本人身份。
- **认证链路故障放行。** 无法确认权限时可能允许未授权访问。只有明确、合法且未超时的拒绝结果能阻断请求。

## 2. 网关输入与路由

### 独立 Envoy

认证、限流和采集均使用 VM 中的入口 Service 身份。以 Helm release `deepseek`、命名空间 `ai` 为例，`POST /authorize` 只用 `"service": "ai/deepseek"` 标识推理池，省略 `upstream_cluster` 和 `port`。入口端口仍用于本地指标，限流与采集的协议保持不变。该身份始终指向推理池本身，模型发现服务 `deepseek-models`、内部路由 `models`、模型端口和 EPP 选中的实例都不参与认证。池配置缺失或非法时停用认证并记录错误。

[独立 Envoy Chart](../../helm/standalone-envoy/README.md) 默认关闭认证。启用后如未指定外部地址，默认调用回环地址 127.0.0.1:8082。测试模拟器按摘要匹配四个合成身份，key-high 和 key-high-b 对应 high，key-middle 对应 middle，key-low 对应 low，生产部署应替换镜像。启用后按认证、限流、采集、可选 EPP 的顺序执行。启用认证时，网关会清除并重新生成下述调度头。其他业务头与正文保持原样。

### Istio 可选认证

默认不安装认证插件。需要时执行 `make wasm`，把 `dist/auth-plugin.wasm` 发布到网关可访问的 HTTP 服务。复制 [配置示例](../../configs/auth-istio.example.json)，指定认证服务的出站集群和 authority，并与采集插件保持相同的凭据头顺序。以下命令中的下载地址和集群必须指向同一份 Wasm。认证服务与 Wasm 文件服务分别部署。

```bash
python3 scripts/render_gateway_filter.py --auth --enable \
  --config configs/auth-istio.example.json \
  --wasm-url http://wasm.gateway.svc.cluster.local:8080/auth-plugin.wasm \
  --wasm-cluster 'outbound|8080||wasm.gateway.svc.cluster.local' \
  --output dist/auth-envoyfilter.yaml
```

使用与采集相同的网关命名空间和工作负载标签。认证过滤器优先级为 -10，采集为 0，并发和 Token 限流默认为 10。启用限流拒绝事件后，限流优先级改为 -5，先于采集执行。沿用采集的代理版本约束，默认启用态排除 Istio 1.13。仅在隔离测试环境中按采集测试方式使用 `--omit-proxy-match`，并检查实际过滤器顺序。去掉 `--enable` 重新渲染并应用同名资源即可关闭。

```yaml
enabled: true
istio: true
auth_service_cluster: outbound|8080||llm-token-stats-auth-service.gateway.svc.cluster.local
timeout_ms: 100
api_key_header:
  - x-sfe-api-key
  - Authorization
user_id_header:
  - x-sfe-user-id
log_level: info
```

1. 插件关闭时直接转发。开启后读取当前选中的 `cluster_name`，不从客户端请求头、Host、模型名或路径推断目标。加权路由按选中分支判定，后续改投不会重新执行本次鉴权。
2. 根据 `outbound|8080|v1|deepseek.ai.svc.cluster.local` 可识别 `ai/deepseek` 和端口 8080。多端口场景需另行约定传输方式。不同 subset、入口域名共享同一服务端口授权。仅支持精确匹配，端口取 Service port，不取 targetPort 或网关入口端口。外部上游、空值及无法识别的 Cluster 跳过认证并分类计数。
3. 与采集和限流共用有序候选规则。头名不区分大小写，跳过重复、合并、空值或格式非法的候选。Authorization 只接受 Bearer 并剥离前缀。多个合法值取首个，不按授权结果重选。Wasm 对选中密钥计算 SHA-256，只发送摘要。宿主读取异常与请求头缺失必须区分。
4. 用户头按顺序取首个唯一出现且合法的原值，最多 512 字节，匹配时区分大小写，不裁剪、不改写。无合法值视为未提供。**即使没有 Key 或用户，也要查询认证服务**，由服务端先判定开关和豁免。
5. 传递网关可见的 Method 和去掉首个问号及其后内容的 Path。路径区分大小写，不额外解码、合并斜杠、消解点段或拒绝歧义路径。上游若采用不同规范化规则，可能扩大豁免范围。

## 3. 数据面接口

### POST /authorize

Wasm 异步发送 HTTP JSON，请求期间只暂停当前业务流。示例摘要为合成占位值。

```json
{
  "service": "ai/deepseek",
  "api_key_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "user_id": "user01",
  "method": "POST",
  "path": "/v1/chat/completions"
}
```

| 字段 | 契约 |
| --- | --- |
| service | 必填，独立模式为推理池入口、Istio 为选中路由 Service 的 `namespace/name`，不附带端口 |
| api_key_hash | 可选。成功提取 Key 时发送 SHA-256 小写十六进制摘要。未携带 Key 或所有候选均非法时省略，仍调用认证服务，不发送空串摘要 |
| user_id | 可选，未取得合法用户时省略 |
| method、path | 必填，不发送 Query、业务正文或原始认证头 |

先读取同一时刻的服务配置和授权。服务未配置、关闭或命中豁免直接允许。其余按下表从上至下判定，首个匹配项生效。

| 条件 | reason | 客户端结果 |
| --- | --- | --- |
| 未提供 `api_key_hash` | missing_api_key | 401 |
| 该服务端口没有此 Key 的授权 | service_not_allowed | 403 |
| 白名单非空且用户缺失 | missing_user_id | 403 |
| 白名单非空且不包含该用户 | user_not_allowed | 403 |
| 已授权且白名单为空或匹配 | authorized | 继续 |

认证服务无法从请求区分未携带 Key 和候选全部非法。为兼容外部服务，Wasm 仍将明确拒绝原因 `invalid_api_key` 映射到 401。

格式合法但未知的 Key 与未获该服务授权的 Key 都返回 403。授权服务的正常判定均使用 HTTP 200，例如：

```json
{"allowed":true,"reason":"authorized","customer_id":"c1","customer_name":"客户 A"}
```

```json
{"allowed":false,"reason":"service_not_allowed"}
```

授权成功可选返回 customer_id 和 customer_name，分别最多 128 和 512 个 UTF-8 字节。插件通过请求级内部属性传递已认证的客户信息和 Key 摘要，采集插件核对摘要后才使用。字段缺失或非法时不提供客户身份。开启 customer_lookup 时以客户查询结果为准。

仅在期限内收到 HTTP 200、严格布尔值 `allowed=false` 和上表的拒绝原因之一或 `invalid_api_key`，才返回对应状态及 OpenAI 兼容 JSON。客户端文案由 Wasm 本地生成，不回显内部错误、白名单、服务名或凭证。

```json
{
  "error": {
    "message": "Access to this service is denied.",
    "type": "permission_denied",
    "code": "service_not_allowed"
  }
}
```

非 200（含认证服务自身的 401/403）、超时、空响应、重复字段、类型错误、未知拒绝原因或内部错误一律放行。Redis 查询失败、相关配置损坏或类型错误不得伪装成“授权不存在”。默认 100ms，不重试，独立超时恢复，忽略迟到结果，不增加等待请求数量上限。

### 优先级排队

外部服务在授权通过时可附带字符串 `inference_tier`，取值为 `high`、`middle`、`low`，区分大小写。响应必填 `allowed` 和 `reason`，可选 `inference_tier`、`customer_id` 和 `customer_name`，含未知字段的响应按协议异常放行。

```json
{"allowed":true,"reason":"authorized","inference_tier":"high"}
```

在独立 Envoy Chart 中启用认证后，入口 Lua 在认证 Wasm 之前无条件移除客户端提供的两个调度头。只有合法 Key 且收到 HTTP 200、`allowed=true`、`reason=authorized` 时，Wasm 才注入以下请求头。

| 请求头 | 值 |
| --- | --- |
| x-inference-tier | 精确匹配当前池 priorities 的等级名，缺省或未知时使用 middle |
| x-llm-d-inference-fairness-id | 当前选中 API Key 的 SHA-256 小写十六进制摘要 |

服务关闭、豁免、插件加载失败、超时或响应异常时，调度请求使用 `middle` 和 `anonymous`。调度 Lua 始终在发给模型前清除这两个头，仅当 `routing.priority_queue.enabled` 开启时才将它们带到 picker。外部服务不能指定任意头或覆盖公平排队身份。

## 4. 管理 API（外部服务设计）

与 Counter Service 保持同一入口风格。Auth Service 的管理和数据接口共用端口，不提供独立管理员认证，不记管理操作审计日志。仅向受信调用方开放，部署环境负责隔离，不能把管理路径发布到业务公网入口。业务故障放行不适用于配置写入，写入失败必须向管理调用方返回错误。

### 4.1 资源与写入

`PUT /auth-config` 创建或完整替换服务端口配置。

```json
{
  "service": "ai/deepseek",
  "port": 8080,
  "enabled": true,
  "exclude_paths": [
    {"exact": "/health"},
    {"prefix": "/public", "methods": ["GET", "HEAD"]}
  ]
}
```

- service 为小写 `namespace/name`，port 为 1–65535 的整数。enabled 为布尔值。exclude_paths 可省略，默认不豁免。每项选 exact 或 prefix 之一，路径非空。methods 省略时匹配全部方法，提供时仅匹配列出的方法。任一条规则命中即豁免。
- 示例中 `GET /health?check=1` 命中，`GET /health/` 不命中。prefix 使用普通字符串前缀，`GET /public-api` 也命中，`POST /public/a` 不命中。仅想豁免子目录时使用 `/public/`。
- 关闭认证保留全部授权，重新开启立即使用已有授权。建议先关闭、写入授权再开启。删除最后一条授权不会自动关闭认证。

`PUT /auth-grant` 创建或完整替换一条服务端口与 Key 的授权。

```json
{
  "service": "ai/deepseek",
  "port": 8080,
  "api_key_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "user_ids": ["user01", "user02"]
}
```

- 摘要匹配 `^[0-9a-f]{64}$`，禁止空字符串的 SHA-256，拒绝原始密钥。必须先存在服务配置，允许在关闭时写入。
- 不设独立启停、过期时间或通配符。user_ids 为用户字符串数组，显式 null 非法。**完整替换时省略 user_ids 或写入空数组都会解除原有用户限制。**
- 无 ETag 和配置版本，最后成功写入生效。预估每个服务端口 100 个 Key 以内，每条授权 100 个用户以内，属于容量假设，不作为硬限制。

### 4.2 查询、删除与批量撤销

下表中服务身份为 `service + port`，授权身份再加 `api_key_hash`。GET、DELETE 通过 query 指定身份，PUT、POST 使用 UTF-8 JSON。

| 接口 | 参数及行为 |
| --- | --- |
| GET /auth-config | 服务身份，返回完整服务配置 |
| GET /auth-configs | cursor、limit，分页列出全部服务配置 |
| DELETE /auth-config | 服务身份，存在授权时返回 409。没有授权时即使已开启认证也可删除，删除后默认放行 |
| GET /auth-grant | 授权身份，返回完整授权 |
| GET /auth-grants | cursor、limit，可选服务身份或 api_key_hash，省略过滤条件时遍历全部授权。不支持按用户反查 |
| DELETE /auth-grant | 授权身份，只删除该服务端口上的该条授权 |
| POST /auth-grants/revoke | 请求体仅含 api_key_hash，撤销此摘要在全部服务端口上的授权 |

沿用[配额管理接口](user-token-quota.md)的响应风格。PUT 成功返回 HTTP 200 和 `{"status":"ok"}`，删除成功返回 `{"status":"deleted"}`。单条查询不存在返回 404。列表返回 `{"configs":[],"cursor":"0"}`，游标作为不透明字符串原样回传，字符串 `"0"` 表示结束。非法输入返回 400，创建授权缺少前置配置返回 409，存储故障返回 5xx。

批量撤销示例：

```json
{"api_key_hash":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
```

成功响应约定为 `{"status":"ok","affected_services":2}`，数量按实际删除的服务端口授权统计。重复执行没有剩余授权时返回 0。以 Redis 执行顺序为准，撤销前写入的授权被删除，撤销后可以重新授权。撤销不终止已通过认证的流，也不维护永久吊销名单。

## 5. 完整系统部署、运行及验收目标

- 独立 Auth Service 默认两个无状态副本，提供认证、管理、健康检查、指标及 Wasm 下载。直接读取与限流共享的 Redis，不缓存授权。下一次成功读取即看到已提交的变化。需要保持 Redis 数据持久性，服务配置丢失会导致默认放行。
- 认证作为发行包可选组件提供，应用认证 EnvoyFilter 后插件默认开启。Redis 清单移到公共目录，保留原有对象名称与数据。组件名称、部署顺序及回退见[实现计划](plan/api-key-auth.md)。
- 支持 LOG_LEVEL。认证拒绝和重复故障首条详细记录，随后定期汇总，故障恢复单独记录。禁止记录正文、原始密钥、完整请求头或完整鉴权请求。管理变更无审计记录。
- 按服务、端口及固定原因观测请求、授权通过、明确拒绝、正常跳过、故障放行和延迟。禁止用 Key、用户、任意路径或原始 Cluster 作为指标标签。
- 验收覆盖真实 Redis、Istio 正常拒绝与故障转发、三插件顺序、独立部署、发行包升级及独立性能测试。超时不能限制瞬时并发，单独报告慢认证时的等待数和资源占用。单元测试、隔离集群、生产验收分开记录。
