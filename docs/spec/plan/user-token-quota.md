# 用户 token 配额实施计划

状态为拟实现。规则及 API 示例以[功能规格](../user-token-quota.md)为准。本计划按管理写入、请求准入、实时扣减、Doris 补扣四个入口安排代码。下文的新包、表、方法和伪代码均为设计。

## 1. 代码边界

| 代码位置 | 修改内容 |
| --- | --- |
| [Counter Service 入口](../../../components/rate-limiter/rate-limiter/cmd/counter-service/main.go)、[现有 HTTP 处理器](../../../components/rate-limiter/rate-limiter/internal/counter-service/handler/) | 注册规则 CRUD、列表、用量查询和内部 check。新增业务 Service 归属客户端；复用已有归属协议、Host 规范化和凭据约定。保留 `/config`、`/configs` 和并发租约接口。 |
| [限流插件](../../../components/rate-limiter/rate-limiter/internal/plugin/root.go)、[定时器和租约](../../../components/rate-limiter/rate-limiter/internal/plugin/renewal.go) | 扩展请求头阶段的有界异步状态机，先检查 token、再按原规则 acquire 并发租约。释放、续租只面向实际取得的并发租约。 |
| [限流共享模块](../../../components/rate-limiter/shared/go.mod) | 新增 `tokenquota` 包，统一定义键、摘要、数值校验、窗口、规则存储及扣减脚本。Redis 客户端适配放子包，避免 Wasm 链入网络库。根模块通过本地 require/replace 引用同一实现。更新根模块构建上下文，在 `go mod download` 之前复制本地依赖的 go.mod；验证两个模块脱离开发机 go.work 也能构建。 |
| [采集 Wasm](../../../plugins/gateway-observer/)、[观察协议](../../../api/observation/v1/observation.proto)、[Observer](../../../internal/observation/server.go) | 读取可信 Key ID 和原始 user-id，扩展 Start，Observer 冻结归属与用量并提交实时任务。请求及响应回调直接 Continue。 |
| [事件](../../../internal/events/)、[Doris 批处理](../../../internal/consumer/processor.go)、[直写恢复](../../../internal/producer/direct.go)、[消费位点](../../../internal/ingestworker/batching.go) | 将配额结算字段纳入版本化事件、规范编码和 Doris 批次；登记可恢复的待扣明细。增加共用补扣执行逻辑，由当前写入端在回执确认后触发，并运行持久任务扫描。 |

## 2. 管理 API 实现

在现有 Counter Service 的同一个 HTTP mux 上增量注册 token 路由。[并发配置处理器](../../../components/rate-limiter/rate-limiter/internal/counter-service/handler/config.go)继续使用自己的请求模型、响应编码和参数校验。ETag 中间件、管理鉴权策略和结构化错误处理只挂到新增管理路由。并发列表及启动审计继续扫描 `service:config:*`，token 列表只读自己的 index；现有批量导入脚本仍向 `/config` 写入。仅配置并发的实例应能在缺少 token 账本、归属端点或 Doris 连接时启动并提供旧接口及 Wasm 下载。

按[管理 API](../user-token-quota.md#管理-api)分别实现 RuleHandler、ListHandler、UsageHandler。注册更具体的 `POST /token-quotas/check`，确保路由与三段业务 ID 的资源路径无歧义。管理访问控制与网关内部 check 分开配置。限制请求体大小，严格解码 JSON，直接解码 int64，拒绝尾随内容。保留 HTTP 条件头的引号，先判断前置条件，再判断是否相同配置。服务端生成 revision、生效时间和路径 ID；拒绝请求体覆盖它们。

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

两个插件从同一可信流上下文读取开始时间（统一 Unix 毫秒），前置鉴权动态元数据的命名空间和字段路径由部署配置提供。在目标 Envoy 上验证属性的类型、单位和读取时点。任一身份读取超过既有传输边界时记录故障；只有正常读取后的缺头或空值才作为缺少 user-id。服务 ID 归属请求复用[当前查询实现](../../../internal/observation/lookup.go)的 `(request_host, cluster_name, deployment_environment)` 输入约定，两个组件使用同一归属端点和环境配置。

```text
Check(ctx, request):
    若无可信 Key ID → allow
    查询服务归属；明确无映射 → allow；依赖错误 → 503
    R = RuleDigest(provider, service, apiKeyID)
    读取 head 快照和按 request.started 选出的历史版本；推导窗口
    在主节点复核 head 未变，再同时检查 Pstate 和该窗口 used
    如 head 已变 → 在原 deadline 内重新解析一次；仍不一致 → 503
    账本可用且无活动窗口 → allow
    明确命中且缺用户 → missing_user_id
    明确命中且 limit == 0 → quota_exhausted
    已知 used >= limit → quota_exhausted；否则 allow
```

实现分支要短路：明确命中后的缺头、零额度均可在配置确认后判定，无须访问 used；整体账本处于恢复态时走故障放行。读取或解析计数失败返回 503。只有在健康账本读到不存在的计数键时取 0。新规则并发创建时，“规则不存在”的放行也要基于一致的 head 读取。内部请求错误不能映射为业务缺头。

在插件配置中增加可选的顶层 `token_quota`。先分别解析两个功能的启用状态；旧配置省略新段时直接进入原来的并发入口。token 段的配置或初始化失败只禁用 token 检查。单独启用 token 时也要建立独立超时恢复，不能依赖并发模块已启动续租定时器。共同的 `domains` 范围在两种检查前匹配。

双启用时，每条流依次经过 `token_check → concurrent_acquire → finished`。token 回调、派发失败和独立看门狗超时都只能推进一次；进入并发阶段后忽略迟到的 token 拒绝，断流后忽略所有迟到决策。明确的 token 拒绝结束本流，其他结果进入原有并发入口。token 使用自己的有界等待；开始 acquire 时按原配置重新计算其 deadline，原服务端 500 ms Redis 预算和网关看门狗继续生效。这样 token 超时后并发仍有完整的判定机会。业务 upstream cluster 和并发租约条件只用于并发阶段。

## 4. Redis 编码及原子扣减

以下键名和编码由共享包统一实现。配置写、准入读、Observer 和补扣端统一使用同一前缀、hash tag 与编码函数；prefix 配置不得自带花括号，以免改变 Redis Cluster 路由。单主或同槽方案是首版容量验收对象。

### 键名、类型与测试向量

各组件对同一部署使用相同前缀。示例前缀 `P = rl:tq:v1:{tq}:`，其中 `rl:` 沿用 `REDIS_KEY_PREFIX`，`{tq}` 是首版固定的 Redis Cluster hash tag。每套独立限额环境使用独立前缀或 Redis 实例。运行时键与并发限流租约互不复用。规则标识 R 和账户标识 A 的算法如下。

- `D(s1,…,sn)` 为 SHA-256 小写十六进制。对每个字符串依次拼接“四字节大端无符号 UTF-8 字节长度 + UTF-8 原字节”，不使用分隔符或 Unicode 归一化。
- `R = D(provider_id, service_id, api_key_id)`；`A = D(R, user_id, 十进制 window_start_ms)`。版本号不进入 A。
- 测试向量：`provider-1/service-1/key-1` 三个独立参数得到 `R=232b7085903c95627489d5df3992dc2c257fc7c0754005db96f8ed8d4d895fa9`。用户 `alice`、窗口开始毫秒 `1796864400000` 得到 `A=f78c71de0ce3d6742824ca0ddc75a09f0a854d9346392473e501889b54231c88`。

| 完整键模板（P 按上述定义展开） | Redis 类型与内容 | 读写及保留 |
| --- | --- | --- |
| `Pindex` | ZSET，score 固定 0，member 为 R | 管理列表按 member 翻页；停用保留。 |
| `Prule:R:head` | STRING，最新接受的 revision 十进制 | 配置写入的 CAS 条件、查询 ETag。 |
| `Prule:R:rev:N` | STRING，不可变配置 JSON，含业务 ID、revision、enabled、periods、effective_at_ms、时间表实际启用点 | 供查询和历史结算读取；撤销未来安排也保留审计内容。 |
| `Prule:R:timeline` | ZSET，score 为生效毫秒，member 为定宽 19 位十进制版本 | 以请求开始毫秒倒序选首个有效版本；同毫秒取较高版本。撤销待生效版本时移出时间线。 |
| `Pused:A` | STRING，非负十进制 int64 | 准入读、扣减写。健康账本中首次出现的账户按 0 处理；允许实际值高于上限。 |
| `Pseen:observation_id` | STRING，冻结结算的摘要 | 跨账户唯一。相同观察和摘要返回已处理，摘要不同隔离为冲突。 |
| `Pstate` | STRING，`ready` 或 `rebuilding` | 首次经初始化才能置 ready；缺失或重建时普通准入按故障放行，普通扣减等待恢复。 |

例如，上述 alice 的已用量键为 `rl:tq:v1:{tq}:used:f78c71de0ce3d6742824ca0ddc75a09f0a854d9346392473e501889b54231c88`。若观察 ID 为 `7f6c2a90-4b13-4b68-9d21-67283e0c5f44`，实时扣减与补扣均检查 `rl:tq:v1:{tq}:seen:7f6c2a90-4b13-4b68-9d21-67283e0c5f44`。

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

在 `Start` 增加可选 `QuotaIdentity quota_identity = 23`，子消息只含 `api_key_id`、`user_id`。目前字段用到 22，旧保留号和保留名继续有效。采集插件的既有 authority、请求时间、统计用候选用户头和临时 Bearer 路径保持各自用途。协议修改后执行 `make generate`。以新旧消息交叉测试可选字段缺失、最大帧预算和敏感字段过滤。

按[结算事件契约](../user-token-quota.md#结算事件契约)扩展事件类型、Schema、规范编码、合成样例和 Doris 映射。消费端将结算用输入、输出与已有上报统计列对照校验。新字段参与新事件摘要，旧事件按旧编码核验。升级读端后再启用生产端。

沿用[现有解析器](../../../internal/adapters/chatcompletions/parser.go)的整帧替换语义。不要在看到首条 usage 时提交，也不要因为前一候选和最后候选数值不同而记冲突。将最终候选自身的字段有效性、归一化冲突和输入输出完整性封装为一个纯函数。现有 `usage_eligible` 同时受观察完整性约束，不能直接作为断流扣减条件。

```text
收到完整 JSON、SSE 首次 Done 或观察收尾:
    冻结最终候选；缺失、无效或冲突则仅记录原因
收到服务归属或历史窗口结果:
    同一 observation 状态所有者调用 trySubmit()
trySubmit():
    若该观察已经提交或 usage、账户尚未确定 → 返回
    固定结算明细和摘要，标记已尝试
    尝试放入有界 Redis 队列；满则计数并继续处理观察帧
finalize():
    再检查一次提前断流；用同一冻结结果生成 usage_observed
    正常交给现有 Sink，独立于实时 Redis 写入结果
```

Redis worker 使用固定数量协程、独立连接池和写超时。使用不可变明细值，不向后台传观察对象、解析器或含正文的缓冲。Observer 收到 `[DONE]` 后若连接保持打开，队列有容量且归属已知，应能在 End 到达前观察到 Redis 累加。身份或规则查询晚到时，通过单一所有者串行推进状态，收尾时仍未能取得规则则落待解析明细。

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
2. 部署 Doris 迁移和兼容读端，再启用可信身份采集、Observer 实时扣减与两种写入端的待扣登记。最后在新窗口为选定 Key + Service 启用准入。关闭准入时允许业务继续转发，已入库的待扣仍处理。
3. 开发阶段执行根目录 `make test`、网关 Wasm ABI 检查和 `make k8s-test-rate-limiter`。通过 `--list-tests` 确认新增用例后定向运行；双插件用 `make k8s-test K8S_TEST_ARGS='--context kind-kind --group coexistence'`。保留实测记录并删除本次 E2E 创建的测试命名空间。
4. 在隔离集群验证同 Key 两个用户、同用户不同 Service、缺头规则优先级、零额度、跨窗 SSE、并发在途超额和配额超限后其余用户仍成功。分别注入 service_lookup、Counter Service、Redis 超时及远程 Wasm 加载故障，核对真实转发与既有并发租约释放。
5. 暂停 Doris 刷盘，验证 Observer 直写 Redis 可先触发下一请求的 429。停 Kafka 后在 Doris 直写模式让实时 Redis 提交失败，验证回执可见后自动补一次；Consumer 路径重复同一恢复矩阵。记录 `[DONE]` 到 Redis 生效的延迟、待补条数和最老年龄、去重和冲突数、故障放行及队列丢弃。日志和指标标签均避免暴露凭据和用户标识。
6. 以真实并发量分别测量准入延迟、单主 Redis 脚本吞吐、每观察去重键内存及补扣追赶速度。采集网关按仓库容量目标对照启用前后 Pod RSS。单测、隔离集群实测和生产验收分别报告。

### 并发兼容验收

| 场景 | 必须观察到的结果 |
| --- | --- |
| 旧插件、旧管理客户端 → 新 Counter Service | 直接运行组件 README 的并发 CRUD、列表和导入示例，核对字段、状态码和游标。带入升级前写入的共享配置、独立配置及活动租约，验证独立槽用满借共享槽、池满拒绝、旧 lease_id 续约与释放。 |
| 新插件用旧配置 → 旧或新 Counter Service | 捕获请求确认 token 检查调用数为 0；沿用既有 acquire、renew、release 路径、超时与自定义拒绝响应。没有配额相关依赖时并发仍能生效。 |
| 新插件双启用 → 旧 Counter Service（混部或回滚） | token 检查返回 404 时只跳过该检查；随后向旧端发原格式 acquire，并发池满仍能拒绝。token 功能的正式启用安排在所有 Counter Service 副本升级完成之后。 |
| 两类规则同时存在 | token 已耗尽或命中且缺头时验证 acquire 调用数为 0；token 有余额但独立和共享槽均满时验证并发拒绝。分别注入 token 查询超时、迟到拒绝和并发依赖故障，验证每条流最多完成一次且现有租约能释放。 |
| 停用、回滚及存储隔离 | 灰度失败先关闭 token 开关并恢复旧配置，再回滚插件或服务；已入库的待扣由兼容结算端继续排空。停用或重建 token 后核查原并发规则、租约数据及列表，确认没有全库清理、键迁移或隐式重置。 |

复用[并发管理契约测试](../../../components/rate-limiter/rate-limiter/internal/counter-service/handler/config_contract_test.go)和[并发依赖故障测试](../../../components/rate-limiter/rate-limiter/internal/counter-service/handler/acquire_fail_open_test.go)，在此基础上增加跨版本和双策略用例。上述场景属于 token 扩展实现后的验收条件。
