# 服务与客户归属查询

Observer 分别查询服务归属和客户归属。两项功能均已实现，部署时仍需与目标环境的第三方接口联调。代码入口见[实现计划](plan/identity-lookup.md)。

- 服务查询使用规范 Host、Observer 配置中的集群和环境，返回服务与供应商的 ID 和名称。
- Observer 对 `api_key_header` 选出的有效 token 原始字节计算 SHA-256，将 64 位小写十六进制摘要写入 `api_key_id`。客户查询使用同一 token 获取客户 ID 和名称。原始凭据不进入事件、数据库或日志。
- 两个查询有界执行。ID、名称和版本按观察冻结，在开始与结果事件中保持一致，经直写或 Kafka 链路保存。未知一侧保留诊断及空字段。

接口对接、缓存及响应映射如下。配置和上线见[组件运行说明](../collection-components.md#归属-api-配置与名称查询)。

## 身份来源

两个 URI 独立生效。URI 非空时只使用对应查询结果及有效缓存。查询失败且无可用缓存时，对应字段全部为 NULL，不切换到其他来源。

| 配置 | URI 非空 | URI 为空 |
| --- | --- | --- |
| service_lookup | 查询完整 service_id、service_name、provider_id、provider_name，状态 mapped | 独立 Envoy 读取入口 VM 配置，Istio 从 cluster 解析 namespace/name，其余字段为 NULL。成功状态 local |
| customer_lookup | 查询 customer_id 和 customer_name，状态 mapped | 认证成功、Key 摘要匹配且两个客户字段都有效时使用认证信息，状态 auth。无可用身份时留空 |

独立 Envoy 的 service_name 由 namespace/release 生成，service_port 固定为 8080。Helm 必填 service_id、provider_id、provider_name，即使启用查询也要提供。Istio 默认不安装认证插件，可[单独启用认证](api-key-auth.md#istio-可选认证)。缺少可信来源时客户信息为空。

Counter Service 从 TOKEN_QUOTA_OBSERVER_CONFIG 读取同一份 observer.json，只使用服务查询和部署参数，凭据从 Secret 获取。独立 Helm 和同命名空间部署使用同一个 ConfigMap。跨命名空间部署须在限流命名空间同步 llm-token-stats-observer ConfigMap 及 llm-token-stats-observer-lookups Secret，并同步挂载自定义 CA。原生清单默认只为 Counter 引入 METERING_SERVICE_LOOKUP_TOKEN，自定义 credential_env 时同步修改此 Secret 引用。修改配置或凭据后滚动重启两个服务。Token 检查与扣账各自查询，独立缓存，按 service_name 精确匹配。启用查询前按返回名称准备规则，原入口规则和余额不会自动迁移。

## 4.2 入口 Host 处理

- 读取网关用于入口路由的 authority，不使用 X-Forwarded-Host、客户端 service/provider 声明、DNS 反查或模型名称补值。
- 原 authority 最多 512 UTF-8 字节，规范域名最多 253 ASCII 字节；在转小写之前拒绝原始输入中的非 ASCII 字符，再校验并剥离端口、转小写、移除一个结尾根点，接受 ASCII DNS 域名和已编码 Punycode。Wasm 对 IP 字面量、缺失、非法或超长输入直接放弃采集，不建立观察流；Observer 的 invalid_host 处理继续支持符合既有契约的直接观察或历史诊断。
- Wasm 对非法或超长输入直接透传，不发送空 Host 的 Start，也不截断后尝试匹配。Kafka 只保存合法规范域名或 null，不保存原始非法 authority、完整 URL 或 query。
- 请求 Host 本身不解释通配符；仅 Wasm 顶层 accepted_request_hosts 使用精确域名、后缀 *.example.com 或全量 * 规则。实施前核对端口处理和 Host 重写，证明捕获的是入口路由所用 Host；若相同 Host/集群/环境仍区分多个服务，先补充映射键。

## 4.3 API key 请求头与临时密钥

api_key 来源已确认，由两个 Wasm 各自的 `api_key_header` 有序数组指定来源，详细规则见[采集配置](gateway-collection.md#91-插件配置)。

- 按配置顺序读取候选请求头的合并值；Authorization 使用 Bearer 解析并剥离前缀，其他头使用原值，保留 token 大小写和字节内容。
- 候选缺失、重复、为空、含逗号或空白、非可见 ASCII、超长，或 Authorization 使用非 Bearer 方案时，尝试下一配置候选；无合法候选时为 invalid_api_key。未配置的头、URL/query/正文、客户端自行上报 ID 和 ext_authz 身份元数据均不作为回退来源。
- api_key 最大长度初始为 4096 字节，协同校验请求头、wire、Start 帧和总内存上限。解析不修改业务原 Authorization；鉴权服务继续决定业务访问，统计归属解析不代替鉴权。
- 检查现有 ext_authz 与 Wasm 的顺序以及头改写行为，保证 Wasm 能读取配置的实际 API key 请求头；若上游鉴权会删除它，需要调整集成以保留该受保护输入，不能悄悄改用其他来源。
- Wasm → Observer 的原始 token 只通过验证过的网格 mTLS/TLS 临时传输，不写入 Kafka、Doris、日志、指标、追踪、错误或磁盘，不打印 Start/wire 消息全文。成功、失败及取消均及时释放引用，可控缓冲尽力清零，不承诺运行时全部副本可擦除。
- 未配置客户查询时优先使用有效认证身份。客户未知时仍保存合法密钥的 api_key_id，原始用量及已知服务字段不受影响。

## 4.4 Observer 配置与以后接入的边界

固定配置位置为 observer.cluster_name、observer.deployment_environment、observer.service_lookup.uri 和 observer.customer_lookup.uri。

集群名称非空、合法 UTF-8、最多 128 字节；环境枚举仅为 `prd`、`stg`、`dev`。集群/环境缺失或非法仍按固定错误拒绝启动，接口未实现不属于配置错误。

配置片段（空 URI 使用上述本地来源；启用时填写完整 HTTP/HTTPS URI 并通过环境变量提供凭据）：

```json
{
  "observer": {
    "cluster_name": "cluster-a",
    "deployment_environment": "stg",
    "service_lookup": {"uri": ""},
    "customer_lookup": {"uri": ""}
  }
}
```

配置、事件 Schema、样例及部署上下文现已统一使用 `prd/stg/dev`。旧值没有兼容别名；历史记录不重写，旧格式开发消息不接入新契约。

每个 service_lookup/customer_lookup 支持 uri、credential_env、ca_file、max_requests_per_second 和 cache。

uri 为空时不调用第三方；非空时将完整 HTTP/HTTPS 端点直接使用，不拼接路径。URI 禁止 userinfo、query 和 fragment；地址、认证凭据不进入 Kafka 事件。

credential_env 为环境变量名，ca_file 仅在 HTTPS 下用于补充私有 CA，HTTP 不读取该文件；HTTPS 不关闭证书或主机名校验。凭据轮换后重启 Observer 读取新值。

执行与资源配置：

| 字段 | 默认值 | 约束与行为 |
| --- | --- | --- |
| observer.lookup_timeout_ms | 200 | 1–2000 ms；每个请求的两侧并行等待；共享任务沿用首次发起的截止时间，加入者不延长任务 |
| observer.lookup_max_concurrency | 64 | 1–256；最多同时接纳这些发起新远端任务的请求，每请求最多两个 HTTP 调用及一个临时 token；不排队。命中缓存、合并等待不占额度，未命中侧额度不足为 lookup_overloaded，符合条件时回退旧值 |
| observer.service_lookup.max_requests_per_second / customer_lookup.max_requests_per_second | 1000 | 每接口独立令牌桶，容量与每秒速率相同；0 表示使用默认值，上限 100000；不足时 lookup_overloaded，不等待 |
| HTTP 响应正文 / 响应头上限 | 各 8192 字节 | 正文超限为 lookup_invalid_response；HTTP 连接、TLS、鉴权和服务错误按第 4.8 节分类 |

HTTP 客户端总超时为 2 秒；拨号（含 DNS 解析）和 TLS 握手另各设独立的 2 秒超时。请求仍按查询截止时间返回；Transport 在请求结束后继续执行的连接建立流程受上述阶段超时约束，失败连接关闭后释放每主机连接额度。阶段超时归类为 lookup_timeout。

服务和客户查询各自保留可用结果。到达截止时间时冻结同一观察的归属快照，迟到结果不回写；观察清理不会延长查询或影响已保存的 End。

HTTP 不读取 ca_file；其 x-remote-data 和业务 api_key 的传输保护由部署链路提供。HTTPS 使用至少 TLS 1.2、系统 CA 及可选附加 CA，Observer 运行镜像包含系统 CA bundle，证书和主机名验证始终启用。

两种协议均不使用环境代理、不跟随重定向、不自动重试；HTTPS 失败不自动降级到 HTTP。不记录完整请求/响应正文或凭据，responseMsg 仅按第 4.9 节脱敏记录；不保存 token 用于刷新；成功结果缓存见第 4.10 节，不缓存失败结果。

第三方实际调用配额需在部署时据实调整，采集失败继续 fail-open；本地合成服务验证不等于真实第三方或生产 TLS 已验收。上述收尾保证限于 Observer 正常运行期间，不扩大进程退出、Kafka 投递或 Doris 可见性保证。

成功解析结果的版本摘要已加入唯一事件模型：mapping_version 为 `[规则版本, cluster_name, deployment_environment, request_host, service_id, provider_id]` 的规范 JSON SHA-256，customer_mapping_version 为 `[规则版本, cluster_name, deployment_environment, api_key_id, customer_id]` 的同类摘要。

二者均为 64 字符小写十六进制，排除密钥原文及进程随机值；占位结果版本均为 null。测试成功结果可生成摘要，不能将其称为第三方目录发布版本。

## 4.5 HTTP 公共协议与请求头认证

两个接口统一使用 HTTP/HTTPS、POST 和 UTF-8 JSON。请求与 data 内的归属字段使用 snake_case，响应外层固定使用 responseCode、responseMsg、success、data。

每次查询返回唯一归属，不提供批量或分页；JSON 根节点为对象。成功要求 HTTP 200、responseCode="000000"、success=true，原有归属 ID 与名称放入 data 对象。请求头示例：

```http
Content-Type: application/json
Accept: application/json
x-remote-data: <接口访问凭据>
```

- `x-remote-data` 是两个接口均必填的单值请求头，直接传入凭据，不加 `Bearer` 前缀。请求头名称按 HTTP 规则大小写不敏感；凭据值不做大小写转换。
- 该凭据认证 Observer 的接口调用身份，与客户查询正文中的业务 `api_key` 分开管理；不得使用业务 token 作为该请求头的值，也不得从业务请求透传同名头。
- 缺少、为空或传输错误的认证凭据返回 HTTP 401、responseCode="401"、responseMsg="Unauthorized"、success=false，data 缺省或为 null。这表示 Observer 的接口访问认证失败，不表示待查询业务 api_key 无效或不存在。
- 实际访问凭据通过环境变量或 Secret 提供，本文只使用占位值；通过每个 lookup 的 credential_env 指定环境变量名，不把凭据硬编码到普通配置、文档或源码。
- 请求头凭据和业务 api_key 均不得进入 URL/query、响应、日志、指标、追踪、异常文本、Kafka 或 Doris。请求体和认证头不得被 HTTP/代理日志及追踪完整采集；业务 api_key 仅临时进入客户查询 JSON 正文，不进入服务查询。
- 响应使用 `Content-Type: application/json`。成功、归属无法唯一确定、入参校验失败均使用 HTTP 200，以 responseCode 区分；认证失败使用 HTTP 401。HTTP 400、429、5xx 保留原故障处理，详见第 4.8 节；不跟随重定向传递凭据。

外层响应契约：

| 字段 | 类型 | 必填 | 规则 |
| --- | --- | --- | --- |
| responseCode | string | 是 | HTTP 200 使用 "000000"、"650013"、"100001"；HTTP 401 使用 "401"。必须为字符串，不接受 JSON 数字；不兼容旧英文业务码 |
| responseMsg | string | 否 | 可省略或为空串；存在时不接受 null 或其他类型，不参与归属判断；按第 4.9 节记录日志 |
| success | boolean | 是 | 成功为 true，业务失败为 false；不能缺省或为 null |
| data | object 或 null | 成功时是 | 成功时必须为完整归属对象；业务失败时只能为 null 或缺省 |

## 4.6 服务归属查询

端点：`POST /v1/lookup/service`。调用方先完成第 4.2 节的 Host 规范化，以 Observer 固定部署上下文查询服务及供应商。

| 请求字段 | 类型 | 必填 | 约束 |
| --- | --- | --- | --- |
| request_host | string | 是 | 非空规范域名，最多 253 ASCII 字节；小写、无端口、无结尾根点，接受 DNS 域名和 Punycode，不接受 IP、URL 或通配符 |
| cluster_name | string | 是 | Observer 固定配置，非空、合法 UTF-8，最多 128 字节 |
| deployment_environment | string | 是 | Observer 固定配置，仅接受 `prd`（生产）、`stg`（预发布）、`dev`（开发），不接受旧值、别名或大小写变体 |

请求示例（同时携带第 4.5 节请求头）：

```json
{
  "request_host": "model.example.com",
  "cluster_name": "cluster-a",
  "deployment_environment": "stg"
}
```

HTTP 200 响应：

```json
{
  "responseCode": "000000",
  "responseMsg": "请求处理成功",
  "success": true,
  "data": {
    "service_id": "721d8ecf-b9fa-48e0-8413-e06f59ec3d18",
    "service_name": "sfe-platform-ibc5t0ui",
    "provider_name": "SFE-PLATFORM",
    "provider_id": "PROJECT_D2EF1F14393B409E8F5675DC6DDE0EFC"
  }
}
```

| data 字段 | 类型 | 必填 | 约束 |
| --- | --- | --- | --- |
| service_id | string | 是 | 稳定服务 ID，非空、合法 UTF-8，最多 128 字节 |
| service_name | string | 是 | 服务展示名称，非空、合法 UTF-8，最多 512 字节 |
| provider_id | string | 是 | 该服务所属供应商的稳定 ID，非空、合法 UTF-8，最多 128 字节 |
| provider_name | string | 是 | 供应商展示名称，非空、合法 UTF-8，最多 512 字节 |

请求和成功响应的上述字段均不接受 null、数字或数组；两项 ID 及两项名称必须同时有效。相同 `[cluster_name, deployment_environment, request_host]` 必须解析出唯一服务和供应商，不能从多条冲突映射中任取一条；允许多个 Host 对应同一服务。

无登记映射或查询出多条映射均返回 HTTP 200、responseCode="650013"、success=false，data 缺省或为 null。第三方入参检查失败，包括参数 ID/Host 为空或 Host 无法解析出 service_name，返回 HTTP 200、responseCode="100001"、success=false；其他内部故障仍按 HTTP 5xx 处理，不返回半成功结果。

provider_id 仅表达服务所属供应商，不推断隐藏后端或重试的实际执行方。

## 4.7 客户归属查询

端点：`POST /v1/lookup/customer`。该接口只接受业务 token，不接收客户端自行上报归属或部署上下文作为查询条件。

| 请求字段 | 类型 | 必填 | 约束 |
| --- | --- | --- | --- |
| api_key | string | 是 | api_key_header 选出的原始 token；Authorization 不含 Bearer 前缀；1–4096 字节，仅接受可见 ASCII（0x21–0x7E）且排除逗号，保留大小写及原文内容 |

请求示例（使用合成 token，同时携带独立的 `x-remote-data` 请求头）：

```json
{
  "api_key": "synthetic-example-token"
}
```

HTTP 200 响应：

```json
{
  "responseCode": "000000",
  "responseMsg": "请求处理成功",
  "success": true,
  "data": {
    "customer_id": "customer-a",
    "customer_name": "客户 A"
  }
}
```

| data 字段 | 类型 | 必填 | 约束 |
| --- | --- | --- | --- |
| api_key_id | string | 否 | 兼容旧接口，Observer 忽略此值 |
| customer_id | string | 是 | 所属客户的稳定 ID，非空、合法 UTF-8，最多 128 字节 |
| customer_name | string | 是 | 客户展示名称，非空、合法 UTF-8，最多 512 字节 |

必填字段均不接受 null、数字或数组。客户 ID 和客户名称必须同时有效。JSON 字符串按正常规则转义，长度和字符限制针对解码后的 token，不能截断、修剪或改变原文。Observer 不得以 api_key_id、摘要或残留身份元数据代替查询输入。

已停用、过期或吊销的密钥，只要仍能确定归属，就返回上述 HTTP 200 结果；该结果不表示允许业务访问，业务权限由独立鉴权决定。未查询到客户归属或查询出多条归属均返回 HTTP 200、responseCode="650013"、success=false，data 缺省或为 null；第三方入参校验失败返回 HTTP 200、responseCode="100001"、success=false。其他内部故障仍按 HTTP 5xx 处理。

查询不返回密钥状态、业务授权或部分归属，不承诺目录已删除记录的历史恢复能力。

service_name、provider_name、customer_name 均为查询时的展示名称，可以随重命名变化；归属唯一性仍以稳定 ID 为准，名称不参与 mapping_version、customer_mapping_version 或事件身份摘要。

内部 Go 类型、Kafka 事件及 Doris 字段已扩展，名称连同 ID 保存为请求快照，具体要求见第 5.2、5.3 和 6.4 节。名称按解码后的 UTF-8 字节数限制为 512 字节，以保持事件和冻结快照有界；超长不能截断后当成功。当前代码已实现上述校验和保存。

## 4.8 错误契约与 Observer 映射

以下描述一次远端调用的原始分类。启用缓存时，瞬时故障可按第 4.10 节回退完整旧值，最终事件保持 mapped；认证或业务明确错误不能回退。

服务和客户接口使用相同的数值字符串错误码。未查询到数据或查询出多条数据都使用 HTTP 200、responseCode="650013"；不再区分未登记与歧义，失败的 data 可以缺省或为 null：

```json
{
  "responseCode": "650013",
  "responseMsg": "无法唯一确定服务/供应商或密钥/客户归属",
  "success": false
}
```

入参校验失败，包括参数 ID 为空、request_host 为空或 request_host 无法解析出 service_name，使用 HTTP 200：

```json
{
  "responseCode": "100001",
  "responseMsg": "无效的参数！",
  "success": false
}
```

x-remote-data 为空、凭据无效或传输错误导致认证失败时，使用 HTTP 401：

```json
{
  "success": false,
  "responseCode": "401",
  "responseMsg": "Unauthorized"
}
```

其余 HTTP 状态保留原故障处理，例如 HTTP 429 仍使用 `{"error":{"code":"rate_limited"}}`。

| HTTP 状态 | 错误码位置和值 | 语义 | Observer 状态 |
| --- | --- | --- | --- |
| 200 | responseCode="000000"，success=true | data 中完整、唯一的服务/供应商或密钥/客户归属 | mapped |
| 200 | responseCode="650013"，success=false | 未查询到数据或查询出多条数据，无法唯一确定归属 | lookup_invalid_response |
| 200 | responseCode="100001"，success=false | 第三方入参检查不合法，包括 ID/Host 为空或 Host 无法解析 service_name | lookup_unavailable |
| 401 | responseCode="401"，success=false | x-remote-data 为空、无效或传输错误，接口认证失败 | lookup_unavailable |
| 400 | error.code=invalid_request | 出站请求与第三方原故障契约不一致 | lookup_unavailable |
| 429 | error.code=rate_limited | 第三方接口限流 | lookup_rate_limited |
| 500 / 503 等 5xx | 不依赖正文 | 第三方内部错误或暂不可用 | lookup_unavailable |

HTTP 适配器按以下规则分类；未配置 URI 且无可用本地身份时保留 lookup_not_implemented：

- 仅 HTTP 200、responseCode="000000"、success=true 且 data 内的归属完整有效时为 mapped。不兼容旧扁平成功响应，不增加切换开关。
- HTTP 200 的外层控制字段缺失或类型错误、未知或旧英文业务码、成功码搭配 success=false、失败码搭配 success=true、成功 data 缺失/null/无效、失败 data 非 null，均为 lookup_invalid_response。归属 ID/名称的既有类型、非空、UTF-8 和长度检查继续生效，不采纳部分结果。
- responseCode 必须为 JSON 字符串，数值 650013、100001 等不转换为字符串。HTTP 200 + responseCode="401" 也是未约定响应，不作为认证失败兼容格式。
- 整个响应含外层包装共用 8192 字节正文上限；重复键、未知字段、非法编码、非法 JSON 均拒绝。responseMsg 不参与状态判断，但存在时必须是字符串。
- 650013 同时表示零条和多条结果，不能根据该码或 responseMsg 推断“未登记”；统一为 lookup_invalid_response，不产生 unknown_host/unknown_api_key，也不任取一项归属。100001 是第三方返回的入参校验失败，按 lookup_unavailable 处理；本地非法 Host/token 仍在调用前分别产生 invalid_host/invalid_api_key，不发送对应请求。
- HTTP 401/403 在响应头确认时同步通知协调器，在缓存锁内登记不可回退的 lookup_unavailable、撤销旧条目及同键尚未冻结的缓存候选。此确认优先于后续超时分类；诊断正文尚未结束也不能把旧归属以 mapped 写入事件。通知不提前释放查询额度或 token，不增加后台正文读取任务。
- HTTP 401 的正文仍由原 worker 在原查询截止时间及 8192 字节上限内读取。正文满足 application/json、大小和严格 JSON 校验，responseCode="401"、success=false 且 data 为 null 或缺省时，将其 responseMsg 按第 4.9 节记录；正文不符、读取失败、超时或超限不改变已确认的 lookup_unavailable 分类，不记录其中的动态字段。HTTP 403 继续只记录固定 HTTP 诊断，不解析正文。
- 查询自身超时或取消为 lookup_timeout；观察流取消仍按第 4.4 节等待原查询截止时间。连接/TLS 故障、实际 HTTP 403 和任意 HTTP 5xx 为 lookup_unavailable，不依赖其错误正文。
- HTTP 400 + invalid_request、429 + rate_limited 保留原错误体匹配规则。旧 HTTP 404/409、普通 404 页面、其余状态与错误体不匹配或其他未约定响应（包括其他 2xx、3xx）为 lookup_invalid_response。
- 本地预算不足为 lookup_overloaded；当前实现不排队、不自动重试。lookup_not_implemented 仅表示内部占位，HTTP 501 按 5xx 故障处理。

两类查询独立保留成功结果。无法从缓存或远端取得有效结果的一侧，该侧查询的 ID、名称和版本均为 null，独立计算的 api_key_id 不受影响；成功结果的 mapping_version/customer_mapping_version 仍由 Observer 计算。两个事件共用冻结快照，不使用迟到结果重写历史事件。Kafka/Doris 保留原事件状态枚举，历史 unknown_host/unknown_api_key 仍可读取，但当前远端适配器不再根据错误码生成这两个状态。

## 4.9 responseMsg 日志

HTTP 适配器在每次查询及归属字段校验结束后，尝试将一条已脱敏、截断并序列化的日志非阻塞入队，由单个后台写入协程通过 Observer 现有标准错误日志输出带默认时间前缀的 JSON 记录：event=identity_lookup_response、level、lookup_type（service/customer）、http_status、responseCode、success、responseMsg、status。

成功为 INFO/mapped，失败为 WARN 及固定映射状态；HTTP 尚无响应时省略 http_status。没有取得有效外层字段时仅记录固定诊断字段，不打印原始错误或正文。

success 保留远端标志，status 表示该次 HTTP 调用的本地分类，缓存回退后的事件状态另按第 4.10 节确定；外层有效而 data 无效时，仍记录脱敏后的消息，该次调用状态为 lookup_invalid_response。

- 仅实际 HTTP 调用尝试记录 responseMsg，缓存命中和旧值回退不重放历史消息；实际调用的成功与业务失败均尝试记录 responseMsg；消息省略或为空时省略该日志字段，不影响归属结果。占位 resolver 不调用 HTTP 适配器，不产生此日志。
- 401 的归属失败先于诊断正文处理生效，但仍保留原预算内完成的合法 responseMsg。正文处理结束后仅入队一条日志；超时或不完整正文只记录固定状态，不能为了日志延长查询截止时间或另起读取任务。
- responseMsg 与日志中的 responseCode 先替换当前调用的 x-remote-data 凭据和客户查询业务 token，替换标记为 [REDACTED]；重叠凭据优先匹配较长值，再按 UTF-8 边界截断到 1024 字节，最后转义换行及控制字符。转义后的日志文本长度可增加。
- 日志不打印 URL、请求体、认证头、data 或完整响应，也不回显网络异常文本。消息只用于排障，不参与归属或业务授权。
- responseCode、responseMsg、success、data 包装不进入 Kafka、Doris、映射版本或摘要；仅 data 内校验通过的 ID 和名称进入既有请求快照。


## 4.10 归属结果缓存

服务归属和客户归属分别使用 Observer 实例内的有界 LRU 成功缓存，重启后清空。缓存仅保存已完整校验的 ID、名称和有效期，不保存原始 API Key、请求/响应正文或 responseMsg；失败结果不进入缓存。两个接口可独立设置以下 cache 配置，省略字段采用默认值：

```json
{
  "cache": {
    "enabled": true,
    "max_entries": 10000,
    "ttl_seconds": 1800,
    "stale_if_error_seconds": 900,
    "stale_retry_interval_seconds": 5
  }
}
```

| 字段 | 约束与行为 |
| --- | --- |
| enabled | 默认 true；false 恢复该接口逐次查询，同时关闭查询合并及旧值回退 |
| max_entries | 每接口 1–100000，默认 10000；达到容量按最近访问顺序淘汰 |
| ttl_seconds | 1–86400 秒，默认 1800；从远端完整成功结果被接纳时计算，命中不续期 |
| stale_if_error_seconds | 0–86400 秒，默认 900；TTL 到期后的额外宽限期，0 禁用旧值回退 |
| stale_retry_interval_seconds | 1–300 秒，默认 5；瞬时失败后，同一旧条目在该间隔内不重复查询 |

服务缓存键为规范 request_host、固定 cluster_name 和 deployment_environment 的完整组合。客户缓存键为原始、大小写敏感 API Key 的 HMAC-SHA256，使用该 Observer 启动时随机生成的进程内密钥；摘要仅作内部键，不进入日志、指标、Kafka 或 Doris。

每个实例独立缓存与冷启动；配置和第三方凭据轮换后重启 Observer 生效。

命中缓存先于远端并发额度和速率限制。同一缓存键的并发未命中只发起一次远端调用，其余请求共享结果且不保留自己的原始 token；缓存关闭时不合并。不同键的新任务继续受 lookup_max_concurrency 限制，不增加等待队列。部分命中时，另一侧过载不清除已知结果。

发起任务的并发额度保留至实际 worker 退出，不响应取消的 resolver 不能通过超时绕过额度。

TTL 过期后的首次请求等待刷新，成功后原子替换完整归属并重置 TTL。只有网络/连接故障、超时、HTTP 5xx、符合第 4.8 节契约的 429、以及本地并发/速率额度不足，允许回退宽限期内的旧值。

HTTP 401/403、业务码 100001/650013、非法响应及其他非瞬时错误立即作废旧条目，按既有状态返回；lookup_unavailable 内部区分故障来源，不能仅按该公共状态决定回退。后续瞬时故障不能恢复已作废的条目。

HTTP 401/403 确认时即撤销旧值，所有尚未冻结的候选都受影响。已冻结事件不会被事后修改，后来重新查询的完整成功结果可正常缓存。

瞬时失败后，旧条目在重查间隔内直接返回；间隔结束后由下一次业务观察触发刷新。不存在定时刷新或保存 token 后台重试。宽限期以最后一次成功查询计算，失败、命中和重查均不延长，默认最多沿用至成功后的 45 分钟。

截止时先处理已发布结果，再复核尚未完成侧的缓存资格和硬截止时间，避免超时竞态丢失旧值或使用已作废条目。迟到成功不写缓存；迟到的明确错误仍可作废旧条目，但不改写已冻结事件。

命中或回退均使用既有 mapped、known 状态及完整 ID/名称，映射版本仍只按既有 ID 元组计算。名称和归属变更在缓存刷新后作用于新请求，历史 Kafka/Doris 事件不回源补写。

默认正常情况下最多约 30 分钟反映变更，持续瞬时故障时最多约 45 分钟；容量淘汰或重启可能提前刷新。HTTP 响应包装和缓存来源不新增到事件契约。

/metrics 提供 metering_lookup_cache_service_*、metering_lookup_cache_customer_*：hits_total（新鲜命中）、misses_total（新鲜缓存未命中，含合并与宽限期命中）、shared_waits_total、stale_used_total、refresh_failures_total（填充/刷新或本地准入失败次数）、evictions_total（容量淘汰）及 entries（实际保存条目数，过期惰性清理）。

指标只用两种固定查询类型，不包含 Host、token 或摘要。日志仍仅由实际 HTTP 调用产生，即使最终回退旧值也记录实际查询故障；日志交付保持有界、非阻塞。
