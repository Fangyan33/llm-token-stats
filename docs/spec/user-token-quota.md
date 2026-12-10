# 按用户、API Key 和业务 Service 限制 token 用量

状态：拟实现。已有的 Service 端口并发策略独立生效。 [实施计划](plan/user-token-quota.md)

## 配额和时间窗

每条规则属于一个 `(provider_id, service_id, api_key_id)`。规则定义每天各时段的额度，每个 `user-id` 单独享有全额。计数账户为 `(provider_id, service_id, api_key_id, user_id, window_start_ms)`。同一用户换 Key、换 Service 或进入下一窗口，各自重新计数。Provider 用来区分所属的业务 Service；配置配额不会授予 Key 调用 Service 的权限。

例如 Key K 在 Service A 的白天额度为 100000，夜间为 200000。白天用户甲已用 99000，又有一个请求实际使用 3000，入账后记录 102000。甲在同一窗口的下一次请求返回 429；同用 K 的用户乙仍可用自己的 100000。余额检查不预占，并发请求及 Redis 入账前到达的请求都可能放行。已开始的流一直转发到结束。

- 固定 UTC+08:00，精确到分钟，按左闭右开区间匹配。跨夜窗口使用实际开始日期的配置起始时刻。例如 18:00–09:00 窗口的凌晨请求和迟到补扣均采用前一日 18:00 作为窗口起点。
- 支持全天规则和时段空档，拒绝重叠时段、歧义时段及负数额度。全天可用单条省略起止时间的规则表达。额度 0 是有效规则。
- 单改额度立即生效，当前累计值保留。改时段且当前有活动窗口时，旧窗口结束再切换。若切换点落在新时段中间，第一个新窗口从切换点开始；处于空档时可即时启用。规则管理端保存生效时间和历史版本。Observer 按请求开始时间选窗口，晚到事件不套用今天的时间表。配置版本不进入计数账户，调额不会清零。

## 准入规则

规则绑定可信鉴权结果中的 `api_key_id`。用户维度使用调用方提供的 `user-id` 请求头，依赖调用方保证该身份真实。配额使用归属查询取得的业务 Provider 和 Service，按业务请求开始时间确定窗口。

| 条件 | token 准入结果 |
| --- | --- |
| 无 API Key，或没有匹配到 Key、业务 Service、当前时段的规则 | 放行，包括缺少 `user-id` 的请求 |
| 明确命中规则，`user-id` 缺失或为空 | 返回 400，即使额度为 0 |
| 命中规则且有用户，额度为 0 或 Redis 已用量达到上限 | 返回 429；可在响应中给出距窗口结束的 `Retry-After` 秒数 |
| 命中规则且有用户，已用量小于上限 | 放行，不预扣 |
| 缺少可信 Key ID、归属或规则查询失败，或无法确定已用量 | 放行并记录具体故障；已明确可判定的 400 或零额度 429 无须查询用量 |

超时、异常返回或依赖故障按表放行，鉴权结果仍生效。准入放行后，如果观察侧能独立确定规则和用量，仍可按请求开始时的窗口入账。准入和观察分别查询归属，查询间发生路由映射变化时，结算采用观察侧结果。

## 结算与恢复

| 响应情形 | 最早结算时点 |
| --- | --- |
| 普通 JSON | 完整响应体解析成功，服务端上报的输入和输出 token 都已确定 |
| SSE | 收到 `[DONE]`，所选 usage 完整且无冲突；直接提交，不等待网关 End |
| SSE 提前断开或缺少 `[DONE]` | 观察收尾时所选 usage 完整且无冲突即提交 |
| 缺输入或输出、数值无效、usage 冲突 | 不扣，记录原因。合法的 0 保留 |

SSE 采用 `[DONE]` 前最后一个 `choices=[]` 且 `usage` 为对象的事件。后一个候选整份替换前一个候选，两帧数值有差异无需拒绝扣减。选中帧内部的归一化结果存在矛盾，或输入输出不完整、无效时，记录原因并跳过扣减。

每个观察只结算一次，用量口径为模型服务上报的输入加输出 token。合法零值保留。缓存读写、推理等明细及请求输入估算不加入结算。迟到和补扣沿用原请求窗口。实时扣减失败时，从 Doris 已确认的结算明细补扣。实时扣减和 Doris 持久化均失败时可能漏扣。

## 组件和身份边界

| 组件 | 输入及职责 |
| --- | --- |
| 前置鉴权、限流 Wasm | 从可信鉴权结果取稳定的 `api_key_id`；直接读取 `user-id` 请求头。网关传递的配额身份只有这两项。缺头与读取失败分别处理。 |
| Counter Service | 管理规则；用请求 Host 和本地配置的集群、环境调用 `service_lookup`，取得业务 ID，选择规则并检查 Redis。现有并发策略继续按 Kubernetes Service、端口和 Key 工作，两种限制分别判定。 |
| 采集 Wasm、Observer | 复用观察帧中的 authority 和请求开始时间。Observer 独立执行 `service_lookup`，按观察侧归属和请求开始时的规则解析窗口，不传准入凭据。配额身份与现有统计身份分别保存。 |
| Redis | 提供有效规则版本、用户窗口已用量和全局观察去重。Observer 拿到已定稿的用量及账户后单笔异步直写。 |
| Doris 写入端、补扣执行器 | 两种写入模式都将补扣明细和批次回执持久化。回执可见即可补扣；Redis 暂不可用时保留任务并重试。Observer 直写 Doris 的部署无需 Kafka。 |

## 管理 API

### 与并发限制的兼容契约

Counter Service 在现有 HTTP 服务上新增 `/token-quotas` 路由族。既有调用方继续使用[组件 README 的配置管理 API](../../components/rate-limiter/README.md#配置管理-api)。兼容要求覆盖以下边界。

| 边界 | 要求 |
| --- | --- |
| 旧管理客户端与导入脚本 | `PUT /config` 仍接受原始 `api_key`、`max_concurrent` 或其时段配置及 `enabled`，成功返回 200 和 `{"status":"ok"}`。旧接口沿用原字段校验、错误体、删除约束与分页；`GET /configs` 只列并发规则。ETag 及新的错误对象仅用于 token 管理接口。 |
| 两类规则的依赖 | 端口并发独立规则仍须先有该端口的共享配置。token 规则直接按业务 Provider、Service、Key ID 创建，每名用户独立计数；创建、停用或删除任一类配置都不会隐式修改另一类。 |
| 网关启用条件 | `distributed_limit.enabled` 继续控制并发；新增独立的 `token_quota.enabled`，默认 false。省略新配置时沿用原请求路径，无 token 检查往返，也无需配置归属查询或 Observer。仅开启 token 时只检查 token，不申请租约。 |
| 双策略结果 | token 明确拒绝则跳过并发申请；token 允许、未匹配或依赖故障则执行已启用的并发检查。并发 `/acquire` 只把原有 HTTP 200、`allowed=false`、`reason=limit_exceeded` 解释为策略拒绝，仍使用原可配置状态码和消息。token 的 400/429 由其独立响应契约产生。 |
| Redis 与运行中请求 | 沿用现有前缀下的 `service:config:*`、`service:leases:*` 和 `lease:*`。token 读写使用独立的 `tq:v1:{tq}:` 子前缀。升级后已签发的租约按原 lease_id 续约、释放；重建 token 账本只处理其子前缀。 |

### Token 规则资源

由 Counter Service 在受控管理入口提供。沿用部署方的管理访问控制，管理写入和用户用量查询仅开放给有相应权限的调用方。HTTP 请求和响应使用 UTF-8 JSON。下文的 `{rule}` 代表路径 `/token-quotas/{provider_id}/{service_id}/{api_key_id}`。路径的三项都是稳定业务 ID，每段分别 URL 编码，解码一次；空值、路径分隔符、控制字符或超过 128 个 UTF-8 字节的 ID 返回 400。API 不接收原始 Bearer 密钥作为规则标识。

| 操作 | 请求 | 成功响应 |
| --- | --- | --- |
| 创建 | `PUT {rule}`，带 `If-None-Match: *` 和完整的 `periods` | 201、规则对象、`Location` 及强 ETag。已存在（含停用）返回 412。 |
| 替换或重新启用 | `PUT {rule}`，带上次读取的 `If-Match: "7"` 和完整的 `periods` | 200、最新规则对象及 ETag；规范化后和最新配置相同则保留版本。 |
| 查询单条 | `GET {rule}` | 200、最新接受的配置及 ETag；从未创建返回 404。已停用仍可查询。 |
| 停用 | `DELETE {rule}`，带 `If-Match`，无请求体 | 200、`enabled=false` 的规则对象及 ETag。立即停止限制、撤销待生效安排，保留历史版本和用量；用当前 ETag 再停用返回相同对象。 |
| 列表 | `GET /token-quotas?limit=50&cursor=…` | 200，`{"items":[],"next_cursor":null}`。条目与 GET 规则对象格式相同，含停用项。按规则摘要字典序分页，默认 50，范围 1–200；末页游标为 null。并发修改期间各页反映各次读取时的配置。 |
| 查询当期用户用量 | `POST {rule}/usage`，体为 `{"user_id":"alice"}` | 200、当前窗口及该用户截至查询时的已入账用量。无规则返回 404；有规则但当前无窗口，返回 `{"matched":false}`。 |

**写入规则。** PUT 请求体只包含 `periods`，长度为 1–1440。每项的 `max_tokens` 为 0 到 9223372036854775807 的 JSON 整数；一般时段同时提供两个严格的 `HH:mm` 字符串，起止不能相等。全天只允许一项且同时省略 start、end。拆开跨夜区间后校验重叠，相邻边界允许相接。服务端按开始分钟排序。缺字段、未知字段、重复 JSON 键、越界及类型错误均返回 400。客户端处理大整数时应使用无损整数类型。

例如，首次创建请求如下。

```http
PUT /token-quotas/provider-1/service-1/key-1 HTTP/1.1
Content-Type: application/json
If-None-Match: *

{"periods":[{"start":"09:00","end":"18:00","max_tokens":100000},{"start":"18:00","end":"09:00","max_tokens":200000}]}
```

假设服务端在北京时间 2026-12-10 09:00 接受创建，响应为 201，ETag 为 `"1"`。对同一路径执行 GET 也返回如下结构。

```json
{
  "provider_id": "provider-1",
  "service_id": "service-1",
  "api_key_id": "key-1",
  "revision": 1,
  "enabled": true,
  "effective_at_ms": 1796864400000,
  "periods": [
    {"start": "09:00", "end": "18:00", "max_tokens": 100000},
    {"start": "18:00", "end": "09:00", "max_tokens": 200000}
  ]
}
```

**生效与并发。** 时间均为 Unix 毫秒。GET 表示最后一次接受的管理写入，`effective_at_ms` 是该版本的生效点；待切换期间实际准入仍使用旧时间表。修改比较基准是写入当时实际生效的时间表。完整替换会撤销尚未生效的旧安排，完全相同的目标配置除外。只改数额立即使用原窗口 ID；创建、重新启用或新时段开始适用时，第一个窗口从实际生效点和自然窗口起点中的较晚者开始。停用后重新启用会开始新窗口，旧窗口仍接受迟到结算。版本从 1 递增，条件检查先于相同内容判断。写入回包丢失时，调用方 GET 核对目标配置及版本再决定是否重试。

例如对上例使用 `If-Match: "1"`，保留两段边界、将白天上限改为 80000，响应版本为 2。若 alice 已用 90000，则用量查询返回如下内容，她的下一次请求返回 429。

```json
{"matched":true,"revision":2,"window_start_ms":1796864400000,"window_end_ms":1796896800000,"max_tokens":80000,"used_tokens":90000,"remaining_tokens":0}
```

**错误格式。** 管理接口统一返回 `{"error":{"code":"revision_mismatch","message":"配置版本已变化"}}` 这类对象。`code` 是稳定枚举，`message` 用于人读；不回显密钥、整份头或 Redis 连接信息。

| HTTP | code | 调用方处理 |
| --- | --- | --- |
| 400 / 415 | `invalid_argument` / `unsupported_media_type` | 修正参数、时段、游标、条件头格式或请求类型。 |
| 401 / 403 | `unauthenticated` / `forbidden` | 由管理访问层处理身份或权限。 |
| 404 / 405 | `rule_not_found` / `method_not_allowed` | 检查路径和方法。 |
| 428 / 412 | `precondition_required` / `revision_mismatch` | 创建用 If-None-Match，修改或停用用单一强 If-Match。版本过期或条件不成立时重新读取。对不存在的资源提交 If-Match 同样返回 412。 |
| 503 | `quota_unavailable` | 存储或恢复状态不允许确认结果。管理查询、更新应向调用方报错。 |

## 内部准入 API

限流插件调用 `POST /token-quotas/check`。内部请求示例为 `{"api_key_id":"key-1","user_id":"alice","request_host":"chat.example","request_started_at_ms":1796875200000}`。缺头时省略 user_id；无可信 Key ID 时可直接跳过 token 检查。user_id 按头值区分大小写，不查用户目录。传输或字段读取错误不得伪装成缺头。Host、流开始时间属于已有请求上下文，集群与环境由服务本地配置。插件只接受受信 Counter Service 的合法 200 JSON 决策。

| 200 响应示例 | 网关行为 |
| --- | --- |
| `{"decision":"allow"}` | 继续其余策略，或在全部通过后转发。 |
| `{"decision":"missing_user_id"}` | 命中规则且缺头，向调用方返回 400。 |
| `{"decision":"quota_exhausted","retry_after_seconds":21600}` | 返回 429 和 `Retry-After`，值为距窗口结束的秒数向上取整，下限为 1。 |

内部请求无效返回 400，查询无法完成返回 503。网关收到非 200、未知决策、畸形响应或超时均按本次 token 检查故障放行，其他策略仍可独立作出拒绝决定。管理 API 的 400/503 不参与业务拒绝判断。

## 结算事件契约

只有 `usage_observed` 可以携带可选的 `quota_charge` 对象，表示一笔已解析或待解析的 token 用量。输入和输出均来自服务端上报，须与同一事件的上报用量一致。缺少该字段的旧事件、开始事件以及没有可扣用量的结果均不生成补扣任务。

| 字段 | 冻结和使用时点 |
| --- | --- |
| `observation_id`、`request_started_at_ms` | 复用事件级值，重启或重放时沿用。 |
| `provider_id`、`service_id`、`api_key_id`、`user_id` | 保存 Observer 确定的业务归属与配额身份，使用配额专属的 Key 和用户值。缺少业务 Service 或用户归属则跳过并计数。 |
| `input_tokens`、`output_tokens` | 保留非负原值，二者之和须在有符号 64 位整数范围内。 |
| `resolution`、`rule_revision`、`window_start_ms`、`window_end_ms`、`charge_digest` | 已匹配为 `resolved`，后三类信息齐全。规则存储暂不可用时记 `pending_rule`，保留身份与用量，版本、窗口和摘要留空。已确认没有匹配规则则不生成任务。 |

## 账本一致性与保留

准入、实时扣减与 Doris 补扣使用同一 Redis 账本。账户以规则、原始用户 ID 和窗口起点区分，规则版本变化不单独更换账户。相同观察与相同冻结明细重试只入账一次，同一观察的不同明细隔离为冲突。已用量与去重记录原子可见，整数溢出时保留原账本。账本未初始化或重建时，准入按故障放行，普通扣减等待恢复。

首版不设独立的计数或去重 TTL。窗口结束只停止新请求使用该账户。封存须覆盖 Observer 积压、两种 Doris 投递路径、待补任务和允许的重放范围；没有已验证的封存边界时继续保留。运维使用持久化、备份与禁止淘汰的 Redis；首版同槽吞吐和去重记录内存按实测验收。配置历史从备份恢复，用量可从 Doris 已确认的明细重建；仅实时入账、从未进入 Doris 且 Redis 数据也已丢失的记录无法从 Doris 恢复。
