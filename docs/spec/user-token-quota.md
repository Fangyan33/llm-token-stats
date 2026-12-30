# 按上游 Service、API Key 和用户限制 token 用量

状态：已实现，验证边界见[验收记录](../verification/user-token-quota-verification.md)。已有的 Service 端口并发策略独立生效。 [实施计划](plan/user-token-quota.md)

## 配额和时间窗

每条规则为一组 `(service, api_key_hash)` 设置每天各时段的额度。**每个用户都能使用完整额度。** 系统按 `(service, api_key_hash, user_id, window_start_ms)` 记账。即使用户相同，只要更换密钥、切换 Service 或进入下一个时间窗口，就会分别计数。

轮换密钥前，要先为新摘要配置规则。新密钥使用自己的余额，已用旧密钥放行的请求仍按旧摘要结算。结算时根据最新配置和请求开始时间确定所属窗口。访问权限仍由前置鉴权决定。

`service` 由服务身份来源决定。配置 service_lookup.uri 时，Counter Service 和 Observer 各自按入口 Host 查询，直接使用 service_name 作为规则键，不拼接命名空间。两个进程缓存独立，缓存刷新和故障可能令检查与扣账结果不同。无可用查询结果时跳过该侧 Token 操作，保留并发检查。未配置查询时，独立 Envoy 使用入口服务名，Istio 从请求头阶段的 cluster 解析 `namespace/name`。例如 `outbound|8000|v1|service-1.default.svc.cluster.local` 解析为 `default/service-1`。

同一 Service 的不同端口、subset 和入口域名共用 token 额度。按 namespace/name 配置时，不同命名空间分别计数。查询返回单名时，同一套 Redis 中同名、同密钥摘要、同用户和同窗口共用额度。

例如 Key K 在 Service A 的白天额度为 100000，夜间为 200000。白天用户甲已用 99000，又有一个请求实际使用 3000，入账后记录 102000。

甲在同一窗口的下一次请求返回 429；同用 K 的用户乙仍可用自己的 100000。余额检查不预占，并发请求及 Redis 入账前到达的请求都可能放行。已开始的流一直转发到结束。

- 固定 UTC+08:00，精确到分钟，按左闭右开区间匹配。跨夜窗口使用实际开始日期的配置起始时刻。例如 18:00–09:00 窗口的凌晨请求和迟到结算均采用前一日 18:00 作为窗口起点。
- 支持全天规则和时段空档，拒绝重叠时段、歧义时段及负数额度。全天可用单条省略起止时间的规则表达。额度 0 是有效规则。
- 所有配置修改立即生效，不保存版本、历史配置或待生效安排。只调额度保留累计值；修改时段后，按新时段的自然窗口起点读取对应累计值。结算按当时最新配置，用请求开始时间定位窗口；因此尚未入账的请求可能因改时段改变窗口归属。禁用保留累计值，重新启用继续使用；删除清除规则及所有用户、所有窗口累计值，重建从零开始。

## 准入规则

限流 Wasm 和采集 Wasm 按各自 `api_key_header` 有序候选配置从 Envoy 请求头取出密钥原始字节；两者应保持候选顺序一致。Authorization 使用现有 Bearer 解析，其他头直接取值。

未配置或空配置不提取，详见[采集配置](gateway-collection.md#91-插件配置)。两者调用同一个 SHA-256 函数得到 `api_key_hash`，即 64 个小写十六进制字符。

摘要只覆盖解析出的密钥字节，保留其大小写，计算时不加盐、不附加换行。调用方的摘要请求头和鉴权返回的 Key ID 均不参与 token 规则选择。

用户维度按两个 Wasm 各自顶层 `user_id_header` 有序候选数组提取，两者必须保持候选及顺序一致。省略默认 `["user-id"]`，显式 `[]` 不提取；无有效候选视为缺少用户身份。

头名不区分大小写，候选必须恰好出现一次；值要求非空、非纯空白、合法 UTF-8、最多 512 字节，不含控制字符（允许 Tab），保留原值、不裁剪空白。

首个有效候选同时用于限流检查、采集元数据与配额扣费；采集元数据仍受大小预算约束，超限时省略，不改选其他用户。配置最多 8 个头名，不得重复或使用敏感头，`null`、非数组及非字符串元素非法；配置非法禁用插件功能，宿主读取异常跳过故障功能并放行。依赖调用方保证该身份真实。

网关在请求头阶段固定路由选中的上游 cluster 和请求开始时间，分别用于确定 Service 和配额窗口。

| 条件 | token 准入结果 |
| --- | --- |
| 缺少有效 API key、上游不可识别，或没有匹配到摘要、Service、当前时段的规则 | 放行，包括缺少 `user-id` 的请求 |
| 明确命中规则，`user-id` 缺失或为空 | 返回 400，即使额度为 0 |
| 命中规则且有用户，额度为 0 或 Redis 已用量达到上限 | 返回 429；可在响应中给出距窗口结束的 `Retry-After` 秒数 |
| 命中规则且有用户，已用量小于上限 | 放行，不预扣 |
| 规则查询失败或无法确定已用量 | 放行并记录具体故障；已明确可判定的 400 或零额度 429 无须查询用量 |

超时、异常返回或依赖故障按表放行，鉴权结果仍生效。未配置查询时，准入和结算使用请求头阶段选中的 Service。加权路由按实际选中的分支计数。后续重试或改投其他 Service 时，响应的实际用量仍归请求头阶段选中的 Service。

未配置查询时，若请求头阶段上游为空、不可读、无法按 Istio Kubernetes outbound cluster 解析或属于外部上游，跳过 token 检查和结算。依赖故障导致准入放行后，若 Observer 已取得有效上游且能确定规则与用量，仍可按原窗口入账。

## 结算与恢复

| 响应情形 | 最早结算时点 |
| --- | --- |
| 普通 JSON | 完整响应体解析成功，服务端上报的输入和输出 token 都已确定 |
| SSE | 收到 `[DONE]`，所选 usage 完整且无冲突；直接提交，不等待网关 End |
| SSE 提前断开或缺少 `[DONE]` | 观察收尾时所选 usage 完整且无冲突即提交 |
| 缺输入或输出、数值无效、usage 冲突 | 不扣，记录原因。合法的 0 保留 |

SSE 采用 `[DONE]` 前最后一个 `choices=[]` 且 `usage` 为对象的事件。后一个候选整份替换前一个候选，两帧数值有差异无需拒绝扣减。选中帧内部的归一化结果存在矛盾，或输入输出不完整、无效时，记录原因并跳过扣减。

每个观察只结算一次，用量口径为模型服务上报的输入加输出 token。合法零值保留。缓存读写、推理等明细及请求输入估算不加入结算。迟到用量以结算时最新规则及原请求开始时间定位窗口；规则不存在、禁用或未覆盖请求开始时刻时跳过。

Observer 使用容量 256 的内存队列和两个 worker，每次结算超时 500 ms。队列满时增加 `metering_quota_realtime_queue_dropped_total`，Redis 调用失败、超时或结算冲突时增加 `metering_quota_realtime_debit_failures_total`。结算失败或进程退出可能漏扣，Doris 入库及历史事件重放均不触发结算。超时也可能发生在 Redis 入账后，失败计数不能直接换算成漏扣量。

## 组件和身份边界

| 组件 | 输入及职责 |
| --- | --- |
| 前置鉴权、限流 Wasm | 前置鉴权负责访问授权。限流 Wasm 从所选 API key 原文计算摘要，按 `user_id_header` 提取用户身份并读取 Envoy 的 `cluster_name`，向 token 检查发送摘要及请求上下文。 |
| Counter Service | 管理规则。按查询结果或入口服务选择规则并检查 Redis。并发检查始终按原路由，并将端口计入并发池。 |
| 采集 Wasm、Observer | 采集 Wasm 在请求头阶段把计算出的摘要和同一个 Envoy cluster 随观察开始帧发送。Observer 解出 Service，保存身份与请求开始时间，结算时读取最新配置定位窗口。统计字段 `api_key_id` 由 Observer 对同一有效密钥独立计算 SHA-256，未启用配额时也会写入，`service_lookup` 继续为统计事件提供归属。 |
| Redis | 提供当前规则、用户窗口已用量和全局观察去重。Observer 拿到已定稿用量后单笔异步结算。 |
| Doris 写入端 | 批次确认后，直写模式回收 SQLite 记录，Kafka 模式提交消费位点。Consumer 无需连接 Redis。 |

## 管理 API

两套管理 API 使用相同的请求与响应风格，但规则身份独立：并发按 `(service, port, api_key_hash)`，token 按 `(service, api_key_hash)`，不按端口区分。

管理入口仅向有相应权限的受信调用方开放，使用 UTF-8 JSON。旧 `/config`、`/configs` 及摘要路径形式的 token 管理接口已移除；原始 `api_key` 字段不再被管理 API 接受。

| 操作 | 并发限制 | Token 限额 | 成功响应 |
| --- | --- | --- | --- |
| 创建、完整替换、启停 | `PUT /conn-quota` | `PUT /token-quota` | 200，`{"status":"ok"}` |
| 查询 | `GET /conn-quota` | `GET /token-quota` | 200，规则对象；不存在返回 404 |
| 删除 | `DELETE /conn-quota` | `DELETE /token-quota` | 200，`{"status":"deleted"}` |
| 列表 | `GET /conn-quotas` | `GET /token-quotas` | 200，`{"configs":[],"cursor":"0"}` |
| 用量查询 | `POST /conn-quota/usage` | `POST /token-quota/usage` | 200，用量对象 |
| 用量重置 | 无 | `POST /token-quota/reset` | 200，`{"status":"ok"}` |

GET、DELETE 身份参数放 query；PUT、用量查询及重置放 JSON。并发身份必须提供端口；token 不接受 `port`。两套 PUT 不要求条件头，不返回 ETag，不保存内部配置版本。多次写入以最后成功写入为准。

Token 配额的 `service` 可以是查询返回的单名或小写 `namespace/name`。并发限流的 `service` 仍须使用小写 `namespace/name`。`api_key_hash` 必填且匹配 `^[0-9a-f]{64}$`。并发共享规则显式使用 `SHA256("")`；token 禁止空值、缺失值和这个空 Key 摘要，返回 `400 {"error":"api_key_hash must identify a non-empty API key"}`。所有管理查询不返回明文 Key。

### Token 规则写入与查询

```http
PUT /token-quota HTTP/1.1
Content-Type: application/json

{"service":"default/vllm-mock","api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","enabled":true,"periods":[{"max_tokens":1000000}]}
```

`enabled` 必须显式提供布尔值，`periods` 必填、长度 1–1440。每项必须提供 0 到 9223372036854775807 的整数 `max_tokens`；指定时段须同时提供严格的 `HH:mm` 起止字符串，起止不能相同。全天只允许单条同时省略起止时间。支持跨夜，相邻边界允许相接，拒绝重叠。服务端按开始分钟排序。

缺字段、未知字段、重复 JSON 键、null、类型错误和越界返回 400；客户端处理大整数时须使用无损整数类型。

```http
GET /token-quota?service=default/vllm-mock&api_key_hash=e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a HTTP/1.1
```

返回 `service`、`api_key_hash`、`enabled`、`periods`，不含 revision 或生效时间。查询包含禁用规则。

列表只接受 `cursor`、`limit`。默认 cursor 为 `0`、limit 为 100；limit 为正整数，是 Redis 扫描提示数量，不保证每页条数。两套接口均返回字符串 cursor；即使本页为空，也必须继续到 `"0"`。列表不是并发修改期间的快照，调用方可按规则身份去重。

### 用户用量与重置

用量查询和重置请求均以 `service`、`api_key_hash` 标识规则。用量查询必填 `user_id`：

```json
{"service":"default/vllm-mock","api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","user_id":"alice"}
```

`POST /token-quota/usage` 返回当前窗口的用量，例如：

```json
{"matched":true,"window_start_ms":1796832000000,"window_end_ms":1796918400000,"max_tokens":1000000,"used_tokens":90000,"remaining_tokens":910000}
```

规则不存在返回 404；规则禁用或当前不在时段内返回 `{"matched":false}`。

`POST /token-quota/reset` 携带 `user_id` 时清除此用户所有窗口累计值；省略时清除此规则全部用户、全部窗口累计值。显式空值、null 或空字符串不是“所有用户”，返回 400。重置保留规则及扣减去重记录，不重置 Doris 统计。

统计事件重放不会恢复已清用量。重置前已发起的请求仍可在响应结束后实时扣减。重置与单笔扣减在 Redis 中原子排序，按实际执行先后决定是否被清零。规则不存在返回 404。

DELETE 清除规则和累计值，保留观察去重记录；同身份重建后尚未入账的迟到请求可按新规则扣减，不设请求时间截止线。

### 两项策略和存储隔离

- 并发独立规则仍要求先有该端口共享配置；token 没有共享池，也不要求先创建并发规则。
- `distributed_limit.enabled` 和 `token_quota.enabled` 分别控制两种策略。双启用先检查 token；明确拒绝不申请并发槽，其余结果继续并发检查。每项依赖故障均按自身边界放行。
- 本次为不兼容升级：旧规则、历史版本和累计值不迁移。新并发键空间为 `rl:conn:v2:`，新 token 账本为 `rl:tq:v2:{tq}:`。部署须重新创建规则；旧键不会被新代码读取，也不会自动删除外部 Redis 数据。新版本中后续普通升级须保留当前账本。

### 错误响应

统一为 `{"error":"说明"}`，不回显原始 Key 或连接凭据。无效字段和身份为 400，错误方法为 405，token 不支持的媒体类型为 415。不存在的 token 规则为 404；依赖故障返回 503。并发共享配置仍被独立规则引用时删除返回 409。管理错误与业务准入拒绝分开，不能据此中断业务流。

## 内部准入 API

限流插件调用 `POST /token-quotas/check`。内部请求示例为 `{"api_key_hash":"e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a","user_id":"alice","request_host":"model.example.com","upstream_cluster":"outbound|8000||service-1.default.svc.cluster.local","request_started_at_ms":1796875200000}`。缺少用户头时省略 `user_id`。没有合法 API key 候选时跳过 token 检查。

内部请求中的 `api_key_hash` 必填且必须匹配 `^[0-9a-f]{64}$`。user_id 按头值区分大小写，不查用户目录。传输或字段读取错误不得伪装成缺头。

`upstream_cluster` 取自 Envoy，长度上限为 1024 字节。Counter Service 用部署配置的 Kubernetes 集群域解析，无法识别的合法字符串返回 `allow`。超过长度或类型错误属于无效内部请求。

插件只接受受信 Counter Service 的合法 200 JSON 决策。

| 200 响应示例 | 网关行为 |
| --- | --- |
| `{"decision":"allow"}` | 继续其余策略，或在全部通过后转发。 |
| `{"decision":"missing_user_id"}` | 命中规则且缺头，向调用方返回 400，正文为 `Missing user-id header`。 |
| `{"decision":"quota_exhausted","retry_after_seconds":21600}` | 返回 429，正文为 `Token quota exceeded`，并带 `Retry-After`，值为距窗口结束的秒数向上取整，下限为 1。 |

内部请求无效返回 400，查询无法完成返回 503。网关收到非 200、未知决策、畸形响应或超时均按本次 token 检查故障放行，其他策略仍可独立作出拒绝决定。管理 API 的 400/503 不参与业务拒绝判断。

网关的超限正文采用 UTF-8 纯文本。并发超限默认返回 `Concurrent request limit exceeded`，可通过 `error_response.message` 自定义。token 超限固定返回 `Token quota exceeded`，两类正文用于区分触发策略。

## 实时结算与历史事件兼容

Observer 只在内存中保存以下结算信息。新事件省略 `quota_charge`。

SQLite spool 或 Kafka 中已有的 `usage_observed` 可以携带旧版 `quota_charge`。读取时沿用既有校验，生成 Doris 行、`event_json` 和 `payload_hash` 前移除该字段。

| 字段 | 冻结和使用时点 |
| --- | --- |
| `observation_id`、`request_started_at_ms` | 复用原观察 ID 和请求开始时间。 |
| `service`、`api_key_hash`、`user_id` | 保存 Observer 冻结的 service_name、Wasm 从 Bearer 密钥计算的摘要和用户头原值。无法确定路由 Service 或缺少合法摘要、用户时跳过。 |
| `input_tokens`、`output_tokens` | 保留非负原值，二者之和须在有符号 64 位整数范围内。 |
| `resolution` | 固定为 `pending_rule`，队列保存身份和定稿用量。结算时查最新配置，不冻结配置版本、窗口或扣减摘要。 |

## 账本一致性与保留

准入与实时扣减使用同一 Redis 账本。账户以规则、原始用户 ID 和窗口起点区分，调额不更换账户。相同观察与相同身份、请求开始时间及输入输出明细重试只入账一次，同一观察的不同明细隔离为冲突。已用量与去重记录原子可见，整数溢出时保留原账本。账本无需初始化。Redis 成功返回规则不存在时，Token 检查放行，结算返回 `no_rule`。规则仍在但用户当期用量丢失时，按已用 0 计算，用户重新获得该时段的完整额度。去重记录丢失后，重复提交实时任务可能重复扣减。Redis 访问或解析失败时，管理查询返回 503，业务跳过 Token 检查。

首版不设独立的计数或去重 TTL。窗口结束只停止新请求使用该账户。封存须覆盖未结束的观察和待处理的实时结算任务。没有已验证的封存边界时继续保留。

运维使用持久化、备份与禁止淘汰的 Redis；首版同槽吞吐和去重记录内存按实测验收。账本通过 Redis 持久化与备份恢复。Doris 只存统计事件，无法单独用于重建 token 配额账本。
