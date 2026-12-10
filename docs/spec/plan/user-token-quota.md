# 用户 token 配额实施计划

状态为拟实现。规则及 API 示例以[功能规格](../user-token-quota.md)为准。本计划按管理写入、请求准入、实时扣减、Doris 补扣四个入口安排代码。下文的新包、表、方法和伪代码均为设计。

## 1. 代码边界

| 代码位置 | 修改内容 |
| --- | --- |
| [Counter Service 入口](../../../cmd/counter-service/main.go)、[现有 HTTP 处理器](../../../internal/counterservice/handler/) | 注册规则 CRUD、列表、用量查询和内部 check。从 Envoy cluster 解析上游 Service，复用并发限流的识别规则。保留 `/config`、`/configs` 和并发租约接口。 |
| [限流插件](../../../plugins/rate-limiter/internal/plugin/root.go)、[定时器和租约](../../../plugins/rate-limiter/internal/plugin/renewal.go) | 扩展请求头阶段的有界异步状态机，先检查 token、再按原规则 acquire 并发租约。释放、续租只面向实际取得的并发租约。 |
| [根模块共享包](../../../pkg/) | 规划的 tokenquota 包在此定义键、摘要、窗口和规则校验。Redis 访问归属服务端。 |
| [采集 Wasm](../../../plugins/gateway-observer/)、[观察协议](../../../api/observation/v1/observation.proto)、[Observer](../../../internal/observation/server.go) | 计算 Bearer 密钥摘要，读取原始 user-id 和请求头阶段的 Envoy cluster，扩展 Start，Observer 冻结路由 Service 与用量并提交实时任务。请求及响应回调直接 Continue。 |
| [事件](../../../internal/events/)、[Doris 批处理](../../../internal/consumer/processor.go)、[直写恢复](../../../internal/producer/direct.go)、[消费位点](../../../internal/ingestworker/batching.go) | 将配额结算字段纳入版本化事件、规范编码和 Doris 批次；登记可恢复的待扣明细。增加共用补扣执行逻辑，由当前写入端在回执确认后触发，并运行持久任务扫描。 |

### 现有并发限流的改动范围

`/token-quotas/{namespace}/{name}/{api_key_hash}` 是新增管理路由。现有并发查询已经返回 `api_key_hash`，管理端可直接复制具体 Key 的摘要来配置 token 配额。接入时改动现有 HTTP 入口、共用解析函数和限流 Wasm 的调度。并发规则的管理、匹配与租约存储沿用现有契约。

| 位置 | 实施改动 | 兼容验收 |
| --- | --- | --- |
| [Counter Service 路由注册](../../../cmd/counter-service/main.go)、[并发管理处理器](../../../internal/counterservice/handler/config.go)、[身份参数解析](../../../internal/counterservice/handler/request.go) | 在同一个 mux 增量注册 `/token-quotas`、规则资源、用量查询和内部 check，使用专用处理器。token 的路径参数、摘要校验、访问控制和 ETag 在新增路由内处理。 | 旧 `/config` 仍用 `service`、`port`、可选原始 `api_key` 操作，并返回原有字段和状态码。旧 `/configs` 沿用原游标，原导入脚本可直接运行。 |
| [Key 哈希函数](../../../internal/counterservice/models/config_write.go)、[Service 和端口解析](../../../internal/counterservice/models/service.go) | 将 SHA-256 提取到 `pkg/credentials`，旧 `models.HashAPIKey(string)` 委托给共享函数。把 Service 名校验和 Istio cluster 解析提取到根模块共享包，保留原入口供并发代码调用。 | 同一密钥原始字节的摘要逐字相等，空 Key 仍使用原共享槽摘要。并发解析仍返回 `namespace/name` 和有效 Service 端口，token 账户只使用 `namespace/name`。 |
| [并发运行时](../../../internal/counterservice/handler/acquire.go)、[Redis 并发操作](../../../internal/counterservice/redis/operations.go) | token 规则、计数和去重接入自己的 Redis 键空间。并发处理器及 Redis 规则和租约脚本沿用原实现，已有数据可原地使用。 | Wasm 调用并发 `/acquire` 时仍发送原始 Key、上游 cluster 和 TTL，服务端沿用 500 ms 预算。独立槽用满时可借共享槽。已有租约继续以旧 `lease_id` 续约、释放；token 规则的更新或停用不改变并发池。 |
| [限流 Wasm 配置](../../../plugins/rate-limiter/internal/config/config.go)、[请求入口](../../../plugins/rate-limiter/internal/plugin/root.go)、[看门狗与续租](../../../plugins/rate-limiter/internal/plugin/renewal.go) | 增加独立的 `token_quota.enabled` 和 token 等待状态。将请求头入口从仅依赖并发已就绪，改为按各自功能是否可用分流。双启用时先查 token，允许或故障后进入原 acquire。配置解析须隔离 token 段的校验失败，token 看门狗可在并发关闭时独立运行。 | 省略 token 段时只发原并发调用。token 关闭、配置错误或超时时，已启用的并发判定仍生效。仅启用 token 时无需申请或续租；已发放的并发租约仍由原逻辑处理。 |
| [限流 EnvoyFilter](../../../deploy/rate-limiter/rate-limiter-envoyfilter.yaml)、[配置样例](../../../deploy/rate-limiter/rate-limiter-plugin-config.yaml) | 配置样例说明 token 开关，发布按 Counter Service、结算组件、Wasm、显式启用 token 的顺序执行。切回旧 Wasm 前移除新配置段，适配旧解析器的严格字段校验。 | 已有并发部署可使用原配置滚动升级。保留 ECDS 透传兜底和原并发超限响应。 |

## 2. 管理 API 实现

在现有 Counter Service 的同一个 HTTP mux 上增量注册 token 路由。[并发配置处理器](../../../internal/counterservice/handler/config.go)继续使用自己的请求模型、响应编码和参数校验。ETag 中间件、管理鉴权策略和结构化错误处理只挂到新增管理路由。并发列表及启动审计继续扫描 `service:config:*`，token 列表只读自己的 index；现有批量导入脚本仍向 `/config` 写入。仅配置并发的实例应能在缺少 token 账本或 Doris 连接时启动并提供旧接口及 Wasm 下载。

按[管理 API](../user-token-quota.md#管理-api)分别实现 RuleHandler、ListHandler、UsageHandler。注册更具体的 `POST /token-quotas/check`，资源路径按 `{namespace}/{name}/{api_key_hash}` 注册，校验后拼为 `service=namespace/name`。管理路径、内部 check 及结算事件共用摘要格式校验，严格要求 64 个小写十六进制字符。管理访问控制与网关内部 check 分开配置。限制请求体大小，严格解码 JSON，直接解码 int64，拒绝尾随内容。保留 HTTP 条件头的引号，先判断前置条件，再判断是否相同配置。从路径取得 Service 和摘要，由服务端生成 revision 和生效时间。PUT 请求体只接收 `periods`。

规则存储以 head、不可变 revision、timeline 和 index 四类键组成。规则时间线只包含曾实际生效或仍计划生效的版本。窗口选择先用请求开始时间倒查生效版本，再用 UTC+08:00 的本地日期计算区间。存储的 `schedule_start_ms` 是当前时段安排第一次适用的毫秒；仅调数额时从旧版继承，得以保留当前计数账户。

```text
WriteRule(id, condition, target):
    规范化 target，校验全天、跨夜、区间重叠与额度
    从主节点读取 head、最新目标配置和当前服务端时间 now
    前置条件不满足 → 412；相同目标 → 返回已有对象
    active = 读取 timeline 中 effective_at <= now 的最新版本
    window = FindWindow(active, now)
    停用、首次启用、当前无活动窗口 → effective = now
    只改额度 → effective = now，继承 active.schedule_start_ms
    活动窗口内更改边界 → effective = window.end
    其他新时段安排的 schedule_start_ms = effective
    next = head.revision + 1，构造不可变 revision JSON
    调用发布脚本(head 快照, 本次计算有效的起止毫秒, next, 配置):
        校验 head 仍匹配，Redis 当前时刻仍在该区间，预检所有键类型
        将尚未生效且已被取代的版本移出 timeline
        SET revision(next)，ZADD timeline(effective, padded(next))
        SET head(next)，ZADD index(0, ruleDigest)
    并发变化或跨过边界则重新读取，并检查客户端原条件
```

首次创建后若处于所配时段中间，将首窗起点截到配置生效时刻。普通调额沿用原起点。假设旧白天窗在 18:00 结束，新安排是 17:00–次日 09:00，第一个新窗口为当天 18:00–次日 09:00；其后按自然时段运行。全天窗口按东八区零点切日。停用立即写入禁用版本及新的生效点，历史请求仍可按旧版本结算。

- 查版本使用 `ZREVRANGEBYSCORE timeline started_ms -inf LIMIT 0 1`，同毫秒版本依赖定宽 member 排序。Redis 的 score 只存毫秒，输入限制在可精确表示的时间范围内。额度与累计值始终按十进制 int64。
- 使用 Redis 主节点时间作为管理写入时钟，限制 CAS 重试次数。计算结果的有效区间取当前时段或空档与下一待生效版本的交集，跨界必须重算。对于立即生效的写入，发布脚本以实际发布时刻填入 effective_at_ms；只有开启新时间表时才一起设置 schedule_start_ms。预检受管键类型、版本上限和命令参数，避免在脚本前半段更新索引后因后续命令类型错误而留下不一致的配置。revision 和额度作为无损十进制传递，脚本不得用 Lua 的 JSON 数值编解码重写它们。
- 列表用 `ZRANGEBYLEX` 从上次 R 的开区间取 `limit+1` 项，游标是最后已返回 R 的不透明编码。用 pipeline 批量读取 head 和 revision。用量查询固定本次服务端时间，复用准入的窗口选择与一致性读取，返回 `max(0, limit-used)`。列表、查询均不创建空账户。
- 以表驱动用例对应每个 HTTP 方法、条件头和错误码；加入两客户端携带同一 ETag 并发 PUT、同毫秒更新、取消待生效版本以及 DELETE 后查询历史窗口。

## 3. 准入、并发策略和网关生命周期

两个插件从同一可信流上下文读取开始时间（统一 Unix 毫秒）。在目标 Envoy 上验证属性的类型、单位和读取时点。任一身份读取超过既有传输边界时记录故障；只有正常读取后的缺头或空值才作为缺少 user-id。两插件在请求头回调读取 Envoy 的 `cluster_name`，冻结原值。限流插件用它调用 token check，同一次流的并发 acquire 复用该值。采集插件把它写入 Start。两个 Wasm 各自读取，因此任一个插件故障时另一个仍能工作。沿用鉴权、采集、限流、router 的顺序，在真实 Istio 的加权路由中验证两次读取命中同一分支。既有请求头 Host 门控继续决定是否处理该流。

两个 Wasm 都从 Envoy 合并后的 `request.headers.authorization` 读取值，并复用[现有 Bearer 解析器](../../../pkg/credentials/bearer.go)。保留解析出的密钥原始字节。头缺失、重复、非法或超长时跳过 token 检查和结算。把[并发限流的 SHA-256 实现](../../../internal/counterservice/models/config_write.go)提取到 `pkg/credentials`，由两个 Wasm 和原 `HashAPIKey` 包装调用。token check 请求只包含摘要，既有并发 acquire 继续使用原序列化格式。

把[现有 Istio cluster 解析和 Service 名称校验](../../../internal/counterservice/models/service.go)中两端共用的部分提取到根模块 `pkg/`，由 Counter Service 和 Observer 共用。并发入口继续校验并使用端口；token 路径只取 `namespace/name`。部署为二者配置同一个 Kubernetes 集群域，Counter Service 沿用 `KUBERNETES_CLUSTER_DOMAIN`，Observer 增加对应配置，默认同为 `cluster.local`。`service_lookup` 的超时或统计映射结果不参与 token 检查或结算。

```text
Check(ctx, request):
    若摘要缺失或格式无效 → 400 内部请求错误
    service, _, ok = ParseUpstreamCluster(request.upstream_cluster, clusterDomain)
    若不可识别 → allow，不读取配额规则
    R = RuleDigest(service, request.api_key_hash)
    读取 head 快照和按 request.started 选出的历史版本；推导窗口
    在主节点复核 head 未变，再同时检查 Pstate 和该窗口 used
    如 head 已变 → 在原 deadline 内重新解析一次；仍不一致 → 503
    账本可用且无活动窗口 → allow
    明确命中且缺用户 → missing_user_id
    明确命中且 limit == 0 → quota_exhausted
    已知 used >= limit → quota_exhausted；否则 allow
```

实现分支要短路：明确命中后的缺头、零额度均可在配置确认后判定，无须访问 used；整体账本处于恢复态时走故障放行。读取或解析计数失败返回 503。只有在健康账本读到不存在的计数键时取 0。新规则并发创建时，“规则不存在”的放行也要基于一致的 head 读取。内部请求错误不能映射为业务缺头。

在插件配置中增加可选的顶层 `token_quota`。先分别解析两个功能的启用状态；旧配置省略新段时直接进入原来的并发入口。token 段的配置或初始化失败只禁用 token 检查。单独启用 token 时也要建立独立超时恢复，不能依赖并发模块已启动续租定时器。共同的 `accepted_request_hosts` 范围在两种检查前匹配。

双启用时，每条流依次经过 `token_check → concurrent_acquire → finished`。token 回调、派发失败和独立看门狗超时都只能推进一次；进入并发阶段后忽略迟到的 token 拒绝，断流后忽略所有迟到决策。明确的 token 拒绝结束本流，其他结果进入原有并发入口。token 使用自己的有界等待；开始 acquire 时按原配置重新计算其 deadline，原服务端 500 ms Redis 预算和网关看门狗继续生效。这样 token 超时后并发仍有完整的判定机会。两阶段复用已冻结的 Envoy upstream cluster。并发阶段额外使用解析出的端口并处理租约。

## 4. Redis 编码及原子扣减

以下键名和编码由共享包统一实现。配置写、准入读、Observer 和补扣端统一使用同一前缀、hash tag 与编码函数；prefix 配置不得自带花括号，以免改变 Redis Cluster 路由。单主或同槽方案是首版容量验收对象。

### 键名、类型与测试向量

各组件对同一部署使用相同前缀。示例前缀 `P = rl:tq:v1:{tq}:`，其中 `rl:` 沿用 `REDIS_KEY_PREFIX`，`{tq}` 是首版固定的 Redis Cluster hash tag。每套独立限额环境使用独立前缀或 Redis 实例。运行时键与并发限流租约互不复用。规则标识 R 和账户标识 A 的算法如下。

- `D(s1,…,sn)` 为 SHA-256 小写十六进制。对每个字符串依次拼接“四字节大端无符号 UTF-8 字节长度 + UTF-8 原字节”，不使用分隔符或 Unicode 归一化。
- `R = D(service, api_key_hash)`；`A = D(R, user_id, 十进制 window_start_ms)`。版本号不进入 A。
- 测试向量：`default/service-1` 与密钥 `key001` 的摘要 `e6f0002fd8921ae800f47c1f3ec7e4d3f66e04b2d509946d002247efba747b8a` 两个参数得到 `R=fe7a0a8ea18614c0db53e1c70c3778e285ae80c0828095344a15abb0558357cd`。用户 `alice`、窗口开始毫秒 `1796864400000` 得到 `A=a0bda794b8bfe4a121f0494f3dce11cbf870553733bee7b531b2d065b8497772`。

| 完整键模板（P 按上述定义展开） | Redis 类型与内容 | 读写及保留 |
| --- | --- | --- |
| `Pindex` | ZSET，score 固定 0，member 为 R | 管理列表按 member 翻页；停用保留。 |
| `Prule:R:head` | STRING，最新接受的 revision 十进制 | 配置写入的 CAS 条件、查询 ETag。 |
| `Prule:R:rev:N` | STRING，不可变配置 JSON，含 service、api_key_hash、revision、enabled、periods、effective_at_ms、时间表实际启用点 | 供查询和历史结算读取；撤销未来安排也保留审计内容。 |
| `Prule:R:timeline` | ZSET，score 为生效毫秒，member 为定宽 19 位十进制版本 | 以请求开始毫秒倒序选首个有效版本；同毫秒取较高版本。撤销待生效版本时移出时间线。 |
| `Pused:A` | STRING，非负十进制 int64 | 准入读、扣减写。健康账本中首次出现的账户按 0 处理；允许实际值高于上限。 |
| `Pseen:observation_id` | STRING，冻结结算的摘要 | 跨账户唯一。相同观察和摘要返回已处理，摘要不同隔离为冲突。 |
| `Pstate` | STRING，`ready` 或 `rebuilding` | 首次经初始化才能置 ready；缺失或重建时普通准入按故障放行，普通扣减等待恢复。 |

例如，上述 alice 的已用量键为 `rl:tq:v1:{tq}:used:a0bda794b8bfe4a121f0494f3dce11cbf870553733bee7b531b2d065b8497772`。若观察 ID 为 `7f6c2a90-4b13-4b68-9d21-67283e0c5f44`，实时扣减与补扣均检查 `rl:tq:v1:{tq}:seen:7f6c2a90-4b13-4b68-9d21-67283e0c5f44`。

`used` 与 `seen` 必须在同一原子写入中可见；精确按有符号 64 位上界检查，失败不得写出半笔。冻结摘要为 `D("charge-v1", A, 十进制 window_end_ms, 十进制 request_started_at_ms, 十进制 input_tokens, 十进制 output_tokens)`，全局观察 ID 作为去重键。相同额度因不同输入输出组合产生时也能发现内容冲突。

```go
// 伪代码。调用前按字段约束校验长度，字符串保留原始 UTF-8 字节。
func digest(parts ...string) string {
    h := sha256.New()
    for _, part := range parts {
        var size [4]byte
        binary.BigEndian.PutUint32(size[:], uint32(len(part)))
        h.Write(size[:])
        io.WriteString(h, part)
    }
    return hex.EncodeToString(h.Sum(nil))
}
```

扣减脚本的 KEYS 依次为 state、used、seen；ARGV 为冻结摘要和已检查的十进制增量。示意如下。固定全局观察去重键能发现同一 ID 被写到两个不同账户的情况。

```lua
-- 伪代码。所有可能失败的校验在最后一次写入之前执行。
if redis.call("GET", KEYS[1]) ~= "ready" then return "unavailable" end
local seen = redis.call("GET", KEYS[3])
if seen then
    if seen == ARGV[1] then return "already_applied" end
    return "conflict"
end
local used = redis.call("GET", KEYS[2]) or "0"
local total = add_checked_int64_decimal(used, ARGV[2])
if not total then return "invalid_or_overflow" end
redis.call("MSET", KEYS[2], total, KEYS[3], ARGV[1])
return "applied"
```

`add_checked_int64_decimal` 校验非负、无前导零（单个 0 除外）、最多 19 位，按字符逐位带进位相加，再与 `9223372036854775807` 比较。用一条 MSET 写两个 STRING，避免先增加计数再写去重标记时出现半笔。准入时同样用无损整数比较。测试覆盖 `2^53+1`、int64 上界、溢出、错误类型、零值、重复请求及同 ID 不同摘要。结果未知的超时允许携原 ID 和原冻结明细重试。

## 5. Observer 实时路径和事件格式

在 `Start` 增加可选 `QuotaIdentity quota_identity = 23`，子消息只含 `api_key_hash`、`user_id`。另加 `optional string upstream_cluster = 24` 传递可信的请求头阶段路由上下文，最大 1024 字节，复用现有帧上限。原字段 17 的临时 `api_key` 继续用于统计侧 `customer_lookup` 的查询与清理。Observer 收到 Start 后解析路由并冻结 `service` 和 `api_key_hash`。旧帧缺摘要、摘要非法或上游无法识别时继续统计并跳过配额结算。实时扣减和 Doris 补扣都使用所保存的摘要。统计事件的顶层 `api_key_id` 仍取客户查询结果。响应回调及重试继续使用 Start 固定的 Service。协议修改后执行 `make generate`。以新旧消息交叉测试可选字段缺失、最大帧预算和敏感字段过滤。

按[结算事件契约](../user-token-quota.md#结算事件契约)扩展事件类型、Schema、规范编码、合成样例和 Doris 映射。消费端将结算用输入、输出与已有上报统计列对照校验。新字段参与新事件摘要，旧事件按旧编码核验。升级读端后再启用生产端。

沿用[现有解析器](../../../internal/adapters/chatcompletions/parser.go)的整帧替换语义。不要在看到首条 usage 时提交，也不要因为前一候选和最后候选数值不同而记冲突。将最终候选自身的字段有效性、归一化冲突和输入输出完整性封装为一个纯函数。现有 `usage_eligible` 同时受观察完整性约束，不能直接作为断流扣减条件。

```text
收到完整 JSON、SSE 首次 Done 或观察收尾:
    冻结最终候选；缺失、无效或冲突则仅记录原因
收到历史窗口结果:
    同一 observation 状态所有者调用 trySubmit()
trySubmit():
    若该观察已经提交或 usage、账户尚未确定 → 返回
    固定结算明细和摘要，标记已尝试
    尝试放入有界 Redis 队列；满则计数并继续处理观察帧
finalize():
    再检查一次提前断流；用同一冻结结果生成 usage_observed
    正常交给现有 Sink，独立于实时 Redis 写入结果
```

Redis worker 使用固定数量协程、独立连接池和写超时。使用不可变明细值，不向后台传观察对象、解析器或含正文的缓冲。Observer 收到 `[DONE]` 后若连接保持打开，队列有容量且配额账户已确定，应能在 End 到达前观察到 Redis 累加。统计归属查询的等待不阻塞实时扣减。规则查询晚到时，通过单一所有者串行推进状态。收尾时仍未取得规则且 Service、摘要和用户齐备，则落待解析明细。

## 6. Doris 持久任务、回执与恢复

在[初始化迁移](../../../migrations/doris/metering/)和[升级迁移](../../../migrations/doris/upgrades/)加入以下逻辑表，随包提供迁移 SQL、更新字段文档与 Stream Load 校验。初始化和升级使用各自序列的下一可用编号。待扣和结果分表，使旧批次重放写入任务时无法覆盖已完成状态。

| 拟增表 | 唯一键及主要列 |
| --- | --- |
| `quota_charge_tasks` | `(source_kind, receipt_key, observation_id, payload_hash)`。存事件日期、冻结配额身份、请求开始毫秒、输入输出、解析状态和已知窗口。保存原批次回执定位列。 |
| `quota_charge_resolutions` | `(observation_id, payload_hash)`。仅待解析任务使用，保存首次确定的历史版本、账户、窗口和摘要，或确认无匹配规则的结果。 |
| `quota_charge_results` | `(observation_id, payload_hash)`。保存 `applied`、`no_rule` 或 `conflict`、处理时间及摘要。Redis 返回 already_applied 也落 applied。未确认写成功及溢出需保留诊断，不可误标已完成。 |

`receipt_key` 按来源和完整原生回执主键编码。直写来自 `(observer_source_id, batch_id)`，Consumer 来自 `(kafka_topic, kafka_partition, first_offset, last_offset, batch_id)`。任务关联已有回执时用实际键值，避免不同模式或分区的偏移碰撞。处理相同观察、不同 payload 的冲突沿用已有证据检查；对内容矛盾的金额不再扣第二笔，记录已入账与待核对的信息。

```text
Processor.Process(batch):
    沿用 raw、rejected、冲突证据和日期通知的加载流程
    从 batch 的合格 usage 事件派生确定性的任务行和 label
    Load 并确认任务行可见；再 Load 并确认原生批次回执可见
    非阻塞唤醒补扣协程；返回成功
    直写端随后回收 SQLite 批次；Consumer 随后提交 offset

Recover(batch):
    若已有匹配回执 → 任务已持久化，唤醒扫描后沿原流程回收
    若缺回执 → 使用冻结批次和确定性 label 重放 Process

Settle(task):
    只处理原生回执可见、没有完成结果的任务
    对 pending_rule 用历史配置解析并持久化结果，再提交 Redis
    无匹配规则 → 记 no_rule；存储故障 → 留待重试
    resolved → 调用与 Observer 相同的 Redis 脚本
    applied 或 already_applied → 持久化完成结果
    conflict → 隔离并记录；网络超时 → 保留任务并退避
```

在写入端确认批次后按该批任务键立即尝试补扣，定期扫描作为重启和通知丢失的恢复入口。扫描使用两支按原生键 JOIN 回执的查询拼合直写、Consumer 候选，再反查完成表，分片限量取任务。按分片轮询并给失败任务独立退避，避免故障记录长期占住扫描首批。不要只按请求时间设置单向水位。多副本扫描同一任务允许重复投递，确定性的历史解析、固定的输入和 Redis 脚本保证同一笔只累加一次。待解析的规则历史必须保留；无法确认历史完整时保留任务并告警。

| 崩溃或丢包位置 | 重启后结果 |
| --- | --- |
| 任务已写，Doris 回执未写 | 后台暂不扣；写入端重放，原生回执可见后可扣。 |
| 回执已写，未通知、未回收 SQLite 或未提交 offset | 后台可从持久表发现；重复批次不覆盖完成回执。 |
| Redis 已扣，客户端未收到回包或未写完成回执 | 用同一 ID 重试，收到 already_applied 后写完成回执。 |
| Redis 数据丢失 | 隔离普通结算和准入，恢复规则备份，在受控重建代次重放 Doris 已确认明细（包括已有完成回执），恢复过程中继续收集待扣。完整性核对通过后切换 ready，再追赶积压。 |

## 7. 交付及验收

1. 先实现共享类型、键、历史窗口、配置 CAS 和扣减脚本。跑规则日界、空档、窗口内调额、待切换和同毫秒并发测试。用真实 Redis 验证脚本整数边界、断连、超时重试和原子可见性。
2. 部署 Doris 迁移和兼容读端，再启用密钥摘要采集、Observer 实时扣减与两种写入端的待扣登记。最后在新窗口为选定 Key + Service 启用准入。关闭准入时允许业务继续转发，已入库的待扣仍处理。
3. 开发阶段执行根目录 `make test`、网关 Wasm ABI 检查和 `make k8s-test-rate-limiter`。通过 `--list-tests` 确认新增用例后定向运行；双插件用 `make k8s-test K8S_TEST_ARGS='--context kind-kind --group coexistence'`。保留实测记录并删除本次 E2E 创建的测试命名空间。
4. 在隔离集群验证同 Key 两个用户、同用户不同 Service、缺头规则优先级、零额度、跨窗 SSE、并发在途超额和配额超限后其余用户仍成功。分别覆盖上游不可识别、Counter Service 与 Redis 超时、统计归属查询中断及远程 Wasm 加载故障，核对真实转发与既有并发租约释放。
5. 暂停 Doris 刷盘，验证 Observer 直写 Redis 可先触发下一请求的 429。停 Kafka 后在 Doris 直写模式让实时 Redis 提交失败，验证回执可见后自动补一次；Consumer 路径重复同一恢复矩阵。记录 `[DONE]` 到 Redis 生效的延迟、待补条数和最老年龄、去重和冲突数、故障放行及队列丢弃。日志和指标标签均避免暴露凭据和用户标识。
6. 以真实并发量分别测量准入延迟、单主 Redis 脚本吞吐、每观察去重键内存及补扣追赶速度。采集网关按仓库容量目标对照启用前后 Pod RSS。单测、隔离集群实测和生产验收分别报告。

## 8. 端到端测试用例

以下编号用于实现后的 E2E 验收。以现有 [Kubernetes E2E 手册](../../collection-testing.md#kubernetes-端到端测试)为基础扩展 `coexistence`，通过真实 Istio 网关向模型 fixture 发请求。用真实 Counter Service、Redis、Observer 和 Doris 执行 token 配额链路。需要跑 Consumer 的用例另启真实 Kafka。并发限流独立回归继续使用 `make k8s-test-rate-limiter`。

- 使用 `kind-kind`、Kubernetes 1.22.17、Istio 1.13.5 和 `istio/proxyv2:1.13.5`，每轮使用独立测试命名空间。用例独立建规则、用户和记录标识。普通用例先证明两个插件已加载、规则可命中、正常请求可入账；故障用例再注入故障。用前置鉴权 fixture 放行已登记的测试 Bearer，无需返回 Key ID。使用真实 Istio 路由选择上游。仅在核对统计归属独立性时使用 `service_lookup` fixture。
- 时段用例用测试专用时钟控制管理写入和网关流开始时间，统一用 UTC+08:00。通过 fixture 屏障控制响应、SSE 帧、Doris 回执和故障恢复顺序，按可观测状态有界轮询。需要证明“尚未发生”的断言在对应屏障保持关闭时检查，超时失败并保留诊断。
- 普通准入用例默认关闭并发限制，模型 fixture 正常返回 200。对本地 400/429 同时核对模型侧该请求的命中数为零。对故障放行核对模型确实收到请求、状态码及响应体完整返回、请求在对应超时预算内恢复。按请求关联标识定位事件，再以 `observation_id` 对齐 Redis 去重记录、Doris 明细和完成结果。
- 补扣矩阵中的“两种模式”分别运行 `--group coexistence --observer-output-mode doris` 和 `--group coexistence --observer-output-mode kafka`。直写不部署 Kafka 和 Consumer。Kafka 模式核对实际分区的 offset。收集响应、用量查询、账本、回执、租约与故障触发证据，逐编号记录结果。测试结束用 `kubectl --context kind-kind delete namespaces <本次创建的命名空间>` 清理，保留本地诊断。

### 管理 API 与规则生效

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-M01 | 创建、查询、分页 | 在同一 Counter Service 建立三条 token 规则和一条并发规则。从并发查询响应复制具体 Key 的摘要，以 `/token-quotas/default/service-1/{api_key_hash}` 新建其中一条。用 `If-None-Match: *` 创建 token 规则，再重复创建。查询单条，按 `limit=1` 翻完列表。 | 首次返回 201、Location 和强 ETag；重复创建返回 412；GET 返回 `service=default/service-1`、相同的 `api_key_hash`、规范化规则和同一 ETag。三条 token 规则各出现一次，末页 `next_cursor=null`；`/configs` 只返回并发规则。 |
| TQ-M02 | 并发替换和条件校验 | 让两个管理客户端用同一 ETag 同时提交不同额度。用胜出后的 ETag 重复同一配置，再尝试缺失或过期条件头。 | 两个并发写入正好一个 200、一个 412；版本只增一次。相同配置返回原 ETag；缺条件头返回 428，过期条件返回 412。后续网关用胜出额度判定。 |
| TQ-M03 | 无效写入和受控访问 | 对已生效规则分别提交重叠跨夜时段、缺一端点、负数或溢出额度、带编码斜杠的路由参数、非法 namespace/name、明文 Key 或格式错误的摘要（大写、长度错误、非十六进制）、未知字段、重复 JSON 键；再测试错误媒体类型、未知规则、错误方法和无管理权限访问。 | 各请求返回规格所列 HTTP 状态和错误码，旧规则 ETag、窗口和已用量保持一致。业务网关仍按原额度判定。 |
| TQ-M04 | 查询当期用量 | 对全天有效规则先查新用户，再经网关产生 120 token 后复查。另查不存在的规则及在时段空档中的规则。 | 新用户的用量为 0，查询未创建计数键；入账后窗口、版本、`used_tokens=120` 和剩余额度正确。不存在返回 404，空档返回 `matched=false`。 |
| TQ-M05 | 只改额度立即生效 | 白天额度 1000、已用 900。保持时段边界，先降到 800，再升到 1200。每次写入后查用量并发送业务请求。 | 降额后同一账户仍为 900、剩余 0，下一请求返回 429；升额后尚有 300，下一请求命中模型。窗口起点和 Redis 账户键均一致。 |
| TQ-M06 | 改时段延后切换 | 旧窗口 09:00–18:00。在 12:00 写入新安排 17:00–次日 09:00，分别在 17:59:59.999、18:00:00.000 和次日新窗口验证。 | GET 可读待生效版本及 18:00 生效时刻；18:00 前仍按旧规则。首个新窗口从 18:00 开始，次日按新安排的自然起点 17:00 开始。 |
| TQ-M07 | 停用、重启用与旧流 | 有活动窗口和待生效安排时，先放行一条长流，再带 ETag 停用。停用后查询/发请求，然后重新启用并释放旧流的 usage。 | 停用版本立即生效，列表保留该项，待生效安排取消；停用期间缺头请求到达模型。重新启用从新生效点创建窗口，旧流仍扣停用前的原窗口。 |

### 准入与实时入账

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-R01 | 用户、Key 和上游 Service 隔离 | 规则上限 100。将 `default/service-1`、密钥 `key001` 的摘要、`alice` 的用量记到 100。分别换成用户 `Alice`、密钥 `key002`、同命名空间的 `service-2` 和另一命名空间的 `service-1`，为各组预建独立规则。 | 原账户返回 429。每次只改变一个维度时请求通过，目标账户仅增加本次实际用量。 |
| TQ-R02 | 缺头、零额度与无匹配规则 | 分别访问正额度规则、零额度规则、同 Key 的未配 Service 和时段空档，发送缺失或为空的 `user-id`；再给零额度规则发带用户的请求。用鉴权允许的测试路径补测缺 Authorization、非 Bearer、重复 Authorization 和非法 Bearer。 | 正额度和零额度命中时缺头均为 400；零额度带用户为 429。未配 Service、空档和缺少有效 Bearer 的业务请求到达模型，相关 token 账户保持未入账。 |
| TQ-R03 | Bearer 摘要与共用上游额度 | 使用 `Authorization: Bearer key001`，同时发送指向 `key002` 的伪造摘要头。让两个 Host、不同端口和不同 subset 抵达同一 `default/service-1`，累计至配额阈值后从另一入口请求。 | 准入请求、观察帧和结算明细中的摘要均与并发查询返回的 `key001` 摘要相同。各路径共用 token 计数，达到阈值后其他路径同样返回 429。 |
| TQ-R04 | 东八区边界及 Retry-After | 使用 09:00–18:00 和 18:00–次日 09:00 两段规则，在 09:00、18:00 的边界及前 1 ms 发送请求，跨午夜继续发；在距窗口结束不足 1 秒时触发 429。 | 起点包含、终点排除。凌晨沿用前日 18:00 的账户，09:00 开始白天新账。429 的 `Retry-After` 按剩余秒数向上取整且最少为 1。 |
| TQ-R05 | JSON 实时入账独立于 Doris | 上限 10，隔离 Doris，模型返回输入 7、输出 3，附带模型支持的缓存或推理明细。观察到 Redis 增量后再发下一请求。 | 第一个响应完整返回，Redis 增量为 10 且出现一条去重记录。Doris 回执仍未出现时下一请求已为 429；恢复 Doris 后用量仍为 10。 |
| TQ-R06 | SSE 取最后候选并在 DONE 入账 | fixture 先发 `choices=[]`、用量 3+2 的候选，再发 7+3 的候选，另发一帧带非空 choices 的 usage。每次发帧后用屏障暂停。发 `[DONE]` 后继续保持连接。 | DONE 前入账增量为 0；DONE 到达、网关 End 尚未发生时增量已为 10。忽略非候选帧，两条候选数值不同仍能入账。连接关闭后仍只入账一次。 |
| TQ-R07 | 提前断流与无效 usage | 分别制造不发 DONE 的完整 usage、缺输出或最终候选缺项、所选帧内部冲突、负数或溢出、合法 0+0。打开请求输入估算，用缺 usage 子例验证估算隔离。 | 完整且无冲突的断流在观察收尾入账。缺项和无效子例均无账本增量，记录原因且无待扣行；最终缺项不回填前一帧。0+0 有合法结算和去重记录，余额不变。 |
| TQ-R08 | 跨窗长流 | 17:59:59 开始流，18:00:01 才发送完整 usage 和 DONE；18:00 后另发一个新请求。 | 长流按白天窗口只入账一次，新请求使用夜间账户。核对两次准入和各自结算采用同一请求开始毫秒，旧流未被窗口切换中断。 |
| TQ-R09 | 并行请求不预占 | 上限 10，已用 9。并行提交三条实际各用 4 token 的请求，用屏障确认三条均到达上游再释放响应。 | 屏障打开前已用仍为 9。三条流全部正常完成，最终已用为 21；同用户后续返回 429，另一用户正常转发。 |
| TQ-R10 | 加权路由按实际分支计数 | 同一 Host 和路径加权指向两个 Service。先使一个 Service 的账户耗尽，再发请求覆盖两个分支。用网关路由信息和模型 fixture 命中记录定位实际分支。 | 耗尽分支返回 429，有余额分支正常转发且仅给自身入账。同一条被放行的请求中，限流 check 的 cluster 和 Start 中的 cluster 一致。 |
| TQ-R11 | 改投后仍扣初始 Service | 让请求头阶段选中 Service A，再通过位于两插件之后的测试过滤器更改路由条件并清除 Envoy 路由缓存，使 router 转发到 Service B，由 B 返回完整 usage。分别记录准入 cluster 和模型 B 的真实命中。 | 检查和实时入账均归 A，B 的账户无该请求增量。重放同一观察时仍归 A。 |
| TQ-R12 | 不支持的上游与统计归属独立 | 分别路由至非 Kubernetes 的可达上游、模拟 cluster 属性不可读或为空，并对可识别的 Kubernetes 上游注入 `service_lookup` 超时或返回不同的统计映射。 | 前两类不读取 token 规则、正常转发且无配额结算记录。Kubernetes 上游仍按实际选中的 Service 入账并在耗尽时返回 429。 |
| TQ-R13 | 密钥轮换独立计数 | 用旧密钥在接近阈值时开启一条长流并暂扣响应。给新密钥的摘要配置独立规则，让同一用户用新密钥发请求，再释放旧流并重放旧事件。令客户查询对新旧密钥返回同一个统计 Key ID。 | 新摘要从自己的余额起算。旧流只增加旧摘要账户一次，最终旧账户返回 429，新账户仍按自身用量准入。Doris 顶层统计 `api_key_id` 一致，配额明细的摘要不同。 |

### Doris 补扣、重放与账本恢复

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-D01 | Doris 回执触发补扣 | 两种模式分别只阻断 Observer 到 Redis 的实时写入，保留检查和补扣连接。发送成功的模型响应，待任务行可见后控制批次回执写入。 | 回执前用量不变；回执可见后完成补扣，账户精确增加该笔用量。直写环境无 Kafka；Kafka 模式确认 offset 在待扣行及回执可见后才提交。 |
| TQ-D02 | 回执前后崩溃 | 两种模式分别设两个子例，在待扣行可见但回执缺失时、回执可见但尚未回收 SQLite 或提交 offset 时中止写入进程。重启时复用原 PVC 或原消费组。 | 前一子例在重放补齐回执前不扣减。后一子例即使唤醒通知丢失也能扫描到任务。最终只有一次 Redis 增量和一条对应完成结果，原批次进度可继续。 |
| TQ-D03 | Redis 已写但响应丢失 | 使用测试代理确认 Redis 已执行脚本后丢弃返回；在补扣子例中再模拟写完成结果前重启。调度两个补扣副本或重放同一事件。 | 同一 `observation_id` 的 used 增量与 seen 标记一致；所有后续投递只走已处理分支，最终完成结果为 `applied`。 |
| TQ-D04 | 同 ID 不同明细与数值边界 | 从真实网关请求取得结算事件，重放同一观察 ID 的不同金额或不同账户明细。另以受控账本初值分别验证超过 2^53 的整数和累加超过 int64 上限。 | 冲突产生可定位的诊断，两个账户合计只保留第一笔增量。大整数精确，溢出保持原 used 且不新增对应 seen，不标记完成。 |
| TQ-D05 | 待解析按历史规则补扣 | 在 Observer 解析规则时注入暂时不可用，保留已冻结的上游 Service 和配额身份，写入 `pending_rule`。切换到下一个窗口或新规则版本后恢复查询。 | 补扣依请求起始时间解析旧窗口并持久化解析结果，当前账户无该笔增量。无历史匹配的独立子例记为 `no_rule`。 |
| TQ-D06 | 重建与积压追赶 | 两种模式各准备已完成的 Doris 明细和未处理任务。隔离 token Redis 数据，按计划从规则备份及已确认明细重建；重建期间继续经网关请求。 | 重建期间 token 检查按故障放行，普通扣减等待恢复。切回 ready 后，已完成明细及待扣分别按实际用量恢复且只算一次，达到阈值的下一请求恢复 429。并发配置和活动租约可继续读写。 |

### 依赖故障与真实业务转发

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-F01 | 账本故障 | 以已能拒绝的规则为基线，分别注入 Redis 不可用、配额规则数据损坏或已用量读取错误。恢复每项依赖后重试。另用鉴权拒绝的请求检查边界。 | 无法确认策略时业务正常转发，有对应故障记录；管理用量查询在账本不可用时返回 503。恢复后已知策略再次拒绝，前置鉴权的拒绝仍生效。 |
| TQ-F02 | Counter Service 响应故障与迟到回调 | 分别注入调用失败、非 200、未知决策、非法 JSON、超过截止时间才返回的 HTTP 200 `quota_exhausted` 决策，以及等待期间客户端断开。包含只启用 token 的部署。 | 被允许的请求各触发一次真实上游调用，返回完整响应。看门狗在预算内恢复，迟到决策不终止已转发的流。客户端断开后没有重复恢复、拒绝或租约泄漏。 |
| TQ-F03 | Observer 中断与已开始的流 | 先证明正常观察可入账，再在有余额时断开采集链路或使 Observer 不可用，分批发普通请求和长流。恢复 Observer 后再发新请求。 | 故障期间业务响应完整返回，保留用量未知或漏采的对应证据。恢复后新请求重新入账，已开始的流不因结算失败中断。 |
| TQ-F04 | 远程 Wasm 加载和初始化 | 真实 Istio 下基线验证策略拒绝后，切换到未缓存的不可下载制品或错误摘要，另测 token 段初始化失败。用冷启动网关验证未缓存制品故障，再注入已运行网关的配置更新，最后恢复正确配置。 | 冷启动故障时新工作负载经透传配置转发。热更新期间验证实际生效配置及上游命中，保留 ECDS ACK/NACK 和配置快照。token 段初始化失败时并发仍可按原规则拒绝。修复后用明确的用量阈值验证 token 策略重新生效。 |

### 并发兼容验收

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-C01 | 旧插件、旧客户端接新 Counter Service | 用旧镜像和原配置写入共享、独立规则并持有活跃流。保留 Redis 数据升级服务，继续运行原 CRUD、分页和导入脚本。 | 字段、状态码和旧游标契约匹配；独立槽用完可借共享槽，两池用完按现有响应拒绝；原 `lease_id` 可续约、释放。 |
| TQ-C02 | 新插件加载旧配置 | 分别接旧、新 Counter Service。省略 token 段，停用 token 账本和 Observer，再发起可触发并发阈值的流。 | token 检查调用数为 0；并发按原格式执行 acquire、renew、release，原超时及自定义拒绝响应生效。 |
| TQ-C03 | 新插件双启用、接旧 Counter Service | 模拟滚动升级或回滚，请求命中旧实例的 token 路由 404；分别用空池和已满池发送请求。 | 404 仅跳过 token 检查，原格式 acquire 各发一次；空池转发，满池仍按旧策略拒绝。 |
| TQ-C04 | 双策略顺序及故障隔离 | 双启用。分别触发缺少 `user-id`、token 已耗尽、token 有余额但并发槽满，以及没有有效 Bearer 且共享并发槽已满。再注入 token 超时及迟到拒绝、并发依赖故障。 | token 明确拒绝的请求没有 acquire 调用。无有效 Bearer 时跳过 token 检查，仍按共享并发槽判定。token 故障时并发有完整判定机会；并发故障时已通过 token 检查的请求转发，已取得租约正常释放。 |
| TQ-C05 | 停用、回滚与存储隔离 | 创建 token 待补记录，并占用一个并发租约。关闭 token 开关、恢复旧配置，再回滚插件或服务，保留兼容补扣组件处理积压。 | 活动租约可继续更新和释放，原并发规则可用。已入库的 token 待扣继续完成，操作范围限定在 token 自己的配置与键。 |
| TQ-C06 | 共用摘要、独立配置 | 用并发 `PUT /config` 写入具体 Key 规则。取旧 `GET /config` 返回的摘要，用同一 Service 在新路径创建、更新、停用 token 规则。随后修改原并发配置，再查询 token 规则及用量。 | 两个接口识别同一摘要。token 写入不改变并发配置、活动租约或 `/configs` 结果；并发写入不改变 token 规则版本、状态或已用量。 |

并发兼容用例复用[并发管理契约测试](../../../internal/counterservice/handler/config_contract_test.go)和[并发依赖故障测试](../../../internal/counterservice/handler/acquire_fail_open_test.go)的断言。加载及故障放行结果需记录已覆盖的故障阶段，并注明 Envoy 宿主故障等未覆盖边界。
