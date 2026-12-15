# API Key 认证与服务授权

2026-12-15 · 设计已确认，功能待实现和验收。开发步骤见[实现计划](plan/api-key-auth.md)。

本规格取代早期平台方案中的独立凭证管理与 `ext_authz` 接入设想。新组件不依赖 Istio CUSTOM、外部鉴权提供方或 MeshConfig 变更。已有部署的其他过滤器和本地合成 fixture 不由本设计移除。

## 1. 访问边界

网关按请求头阶段选中的 Kubernetes **Service + Service Port** 判定权限。同一个 Key 能访问多个服务，同一个服务也能授权给多个 Key。每一对服务端口与 Key 都有独立的用户范围。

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

- 认证、采集、限流可单独部署或任意组合。认证拒绝在网关结束，不触发用量采集、Token 检查、并发租约或模型调用。认证通过、豁免或故障放行后，后续插件按各自规则运行，仍可能拒绝请求。
- 认证覆盖所选网关上的全部 HTTP 方法和路径，不受采集、限流的 Host 白名单约束。认证插件不读正文、不改请求头及正文，原始凭证可能到达模型服务。经过其他入口或直连模型的请求不在其保护范围内。
- Key 的创建、轮换、吊销、有效期由外部系统负责。网关根据持有的密钥摘要和授权关系判定访问权，不查询独立 Key 表。外部吊销后必须同步撤销授权。采集的[归属查询](identity-lookup.md)不参与准入。
- 信任调用方声明的 User ID。持有 Key 的人可以声明其他用户身份，白名单无法证明本人身份。
- **认证链路故障放行。** 无法确认权限时可能允许未授权访问。只有明确、合法且未超时的拒绝结果能阻断请求。

## 2. 网关输入与路由

发行包中的认证配置示例，服务地址按部署命名空间、端口和集群域生成。

```yaml
enabled: true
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
2. 原样发送上游 Cluster。Auth Service 将 `outbound|8080|v1|deepseek.ai.svc.cluster.local` 解析为 `ai/deepseek` 和端口 8080。不同 subset、入口域名共享同一服务端口授权。仅支持精确匹配，端口取 Service port，不取 targetPort 或网关入口端口。外部上游、空值及无法识别的 Cluster 跳过认证并分类计数。
3. 与采集和限流共用有序候选规则。头名不区分大小写，跳过重复、合并、空值或格式非法的候选。Authorization 只接受 Bearer 并剥离前缀。多个合法值取首个，不按授权结果重选。Wasm 对选中密钥计算 SHA-256，只发送摘要。宿主读取异常与请求头缺失必须区分。
4. 用户头按顺序取首个唯一出现且合法的原值，最多 512 字节，匹配时区分大小写，不裁剪、不改写。无合法值视为未提供。**即使没有 Key 或用户，也要查询认证服务**，由服务端先判定开关和豁免。
5. 传递网关可见的 Method 和去掉首个问号及其后内容的 Path。路径区分大小写，不额外解码、合并斜杠、消解点段或拒绝歧义路径。上游若采用不同规范化规则，可能扩大豁免范围。

## 3. 数据面接口

### POST /authorize

Wasm 异步发送 HTTP JSON，请求期间只暂停当前业务流。示例摘要为合成占位值。

```json
{
  "upstream_cluster": "outbound|8080||deepseek.ai.svc.cluster.local",
  "api_key_status": "valid",
  "api_key_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "user_id": "user01",
  "method": "POST",
  "path": "/v1/chat/completions"
}
```

| 字段 | 契约 |
| --- | --- |
| upstream_cluster | 网关读取的完整上游 Cluster |
| api_key_status | valid 表示提取成功，missing 表示所有候选均缺失，invalid 表示有候选但无合法值 |
| api_key_hash | valid 时必填，其他状态省略。不得以空串摘要代表匿名 |
| user_id | 可选，未取得合法用户时省略 |
| method、path | 必填，不发送 Query、业务正文或原始认证头 |

先读取同一时刻的服务配置和授权。服务未配置、关闭或命中豁免直接允许。其余按下表从上至下判定，首个匹配项生效。

| 条件 | reason | 客户端结果 |
| --- | --- | --- |
| 未携带 Key | missing_api_key | 401 |
| 候选全部非法 | invalid_api_key | 401 |
| 该服务端口没有此 Key 的授权 | service_not_allowed | 403 |
| 白名单非空且用户缺失 | missing_user_id | 403 |
| 白名单非空且不包含该用户 | user_not_allowed | 403 |
| 已授权且白名单为空或匹配 | authorized | 继续 |

格式合法但未知的 Key 与未获该服务授权的 Key 都返回 403。授权服务的正常判定均使用 HTTP 200，例如：

```json
{"allowed":true,"reason":"authorized"}
```

```json
{"allowed":false,"reason":"service_not_allowed"}
```

仅在期限内收到 HTTP 200、严格布尔值 `allowed=false` 和上表五个拒绝原因之一，才返回对应状态及 OpenAI 兼容 JSON。客户端文案由 Wasm 本地生成，不回显内部错误、白名单、服务名或凭证。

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

## 4. 管理 API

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

## 5. 部署、运行及验收

- 独立 Auth Service 默认两个无状态副本，提供认证、管理、健康检查、指标及 Wasm 下载。直接读取与限流共享的 Redis，不缓存授权。下一次成功读取即看到已提交的变化。需要保持 Redis 数据持久性，服务配置丢失会导致默认放行。
- 认证作为发行包可选组件提供，应用认证 EnvoyFilter 后插件默认开启。Redis 清单移到公共目录，保留原有对象名称与数据。组件名称、部署顺序及回退见[实现计划](plan/api-key-auth.md)。
- 支持 LOG_LEVEL。认证拒绝和重复故障首条详细记录，随后定期汇总，故障恢复单独记录。禁止记录正文、原始密钥、完整请求头或完整鉴权请求。管理变更无审计记录。
- 按服务、端口及固定原因观测请求、授权通过、明确拒绝、正常跳过、故障放行和延迟。禁止用 Key、用户、任意路径或原始 Cluster 作为指标标签。
- 验收覆盖真实 Redis、Istio 正常拒绝与故障转发、三插件顺序、独立部署、发行包升级及独立性能测试。超时不能限制瞬时并发，单独报告慢认证时的等待数和资源占用。单元测试、隔离集群、生产验收分开记录。
