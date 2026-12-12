# 用户 token 配额实施计划

本计划说明如何检查用户余额、结算实际用量和处理故障。规则与 API 见[功能规格](../user-token-quota.md)。下文列出了需要覆盖的场景，已执行的用例及结果以[验证记录](../../verification/user-token-quota-verification.md)为准。

## 1. 代码边界

| 位置 | 职责 |
| --- | --- |
| [Counter Service](../../../cmd/counter-service/main.go)、[并发管理](../../../internal/counterservice/handler/config.go)、[Token 管理](../../../internal/counterservice/handler/tokenquota.go) | 注册 conn-quota、conn-quotas、token-quota、token-quotas、usage、reset；内部 token check 与并发 acquire/renew/release 独立。 |
| [共享类型](../../../pkg/tokenquota/types.go) | 身份、严格时段解析、自然窗口、长度前缀摘要；没有规则版本。 |
| [Token 账本](../../../internal/tokenquota/store.go) | 当前规则、按用户和窗口的累计值、全局观察去重、原子重置与删除。 |
| [Observer](../../../internal/observation/tokenquota.go)、[结算 worker](../../../internal/quotaingest/worker.go) | 冻结身份与服务端定稿用量，异步按最新规则结算；不预查或冻结旧规则。 |
| [投递事件](../../../internal/events/event.go)、[Doris 统计投影](../../../internal/consumer/batch.go) | spool/Kafka 携带待结算明细，Doris 行移除该对象；回执确认后复用结算逻辑补扣。 |

## 2. 管理 API 实现

调用管理接口时直接传入 `api_key_hash`，服务端不会再次计算摘要。并发共享规则必须显式传入空字符串的摘要 `SHA256("")`。Token 配额规则既不接受空值，也不接受该摘要。

两类 PUT 接口都会校验整份请求。传入明文 `api_key`、未知字段、重复键、null 或错误类型都会被拒绝。Token 配额按 Service 计数，传入 `port` 也会被视为未知字段。

| 操作 | 处理方式 |
| --- | --- |
| PUT | 完整替换配置，成功时返回 HTTP 200 和 `status=ok` |
| GET | 读取当前配置 |
| DELETE | 删除配置，同时清除对应的 token 累计值 |
| 列表查询 | 分别用 SCAN 遍历各自的规则前缀。响应包含 `configs` 和 `cursor`，游标为字符串 `"0"` 表示遍历结束 |

更新配置无需提供 ETag。系统不保存内部版本号或变更时间线，也不支持预约生效。新规则的用量从零开始，仍按自然窗口计算起点，创建时间不会改变窗口边界。

并发管理使用 service、port、api_key_hash；独立规则依赖共享配置。并发创建独立规则时 WATCH 共享配置和子规则集合，事务写入配置并 SADD 子规则摘要；删除共享配置时 WATCH 同一集合并扫描独立规则，保持引用约束，不通过内部版本号实现竞争检测。

并发 usage 在一个 Redis 脚本中使用 TIME、HGETALL、ZCOUNT 取得配置和未过期租约数。时段使用同一时刻的东八区分钟数。未生效或不存在的规则仍显示槽位数，容量和剩余为 null。独立查询不把落入共享池的请求归回原 Key。

## 3. 准入、并发策略和网关生命周期

两个插件从同一可信流上下文读取开始时间（统一 Unix 毫秒）。在目标 Envoy 上验证属性的类型、单位和读取时点。API key 和路由身份读取故障按既有边界放行。

用户身份通过共享 `requestmeta.UserID` 按顶层 `user_id_header` 顺序选择，限流检查、采集元数据和扣费使用相同规则；重复、空白、超长、非法 UTF-8 或控制字符候选跳过，均无有效值时作为缺少 user-id，宿主读取异常按故障放行。采集插件一次提取后复用，避免元数据与扣费选中不同用户。

两插件在请求头回调读取 Envoy 的 `cluster_name`，冻结原值。限流插件用它调用 token check，同一次流的并发 acquire 复用该值。采集插件把它写入 Start。

两个 Wasm 各自读取，因此任一个插件故障时另一个仍能工作。沿用鉴权、采集、限流、router 的顺序，在真实 Istio 的加权路由中验证两次读取命中同一分支。既有请求头 Host 门控继续决定是否处理该流。

两个 Wasm 均按 `api_key_header` 有序候选读取 Envoy 合并后的请求头属性，并复用[共享提取函数](../../../pkg/credentials/headers.go)。Authorization 调用 Bearer 解析器去前缀，其他头直接校验原值；缺失或空配置不提取。候选缺失、重复或非法时尝试下一候选。保留解析出的密钥原始字节。所有候选均缺失、重复、非法或超长时跳过 token 检查和结算。把[并发限流的 SHA-256 实现](../../../internal/counterservice/models/config_write.go)提取到 `pkg/credentials`，由两个 Wasm 和原 `HashAPIKey` 包装调用。token check 请求只包含摘要，既有并发 acquire 继续使用原序列化格式。

把[现有 Istio cluster 解析和 Service 名称校验](../../../internal/counterservice/models/service.go)中两端共用的部分提取到根模块 `pkg/`，由 Counter Service 和 Observer 共用。

并发入口继续校验并使用端口；token 路径只取 `namespace/name`。部署为二者配置同一个 Kubernetes 集群域，Counter Service 沿用 `KUBERNETES_CLUSTER_DOMAIN`，Observer 增加对应配置，默认同为 `cluster.local`。

`service_lookup` 的超时或统计映射结果不参与 token 检查或结算。

```text
Check(ctx, request):
    若摘要缺失或格式无效 → 400 内部请求错误
    service, _, ok = ParseUpstreamCluster(request.upstream_cluster, clusterDomain)
    若不可识别 → allow，不读取配额规则
    R = RuleDigest(service, request.api_key_hash)
    读取当前规则原始 JSON，用 request.started 推导自然窗口
    在主节点复核规则 JSON 未变，再同时检查 state 和该窗口 used
    如规则 JSON 已变 → 在原 deadline 内重新解析一次；仍不一致 → 503
    账本可用且无活动窗口 → allow
    明确命中且缺用户 → missing_user_id
    明确命中且 limit == 0 → quota_exhausted
    已知 used >= limit → quota_exhausted；否则 allow
```

实现分支要短路：明确命中后的缺头、零额度均可在配置确认后判定，无须访问 used；整体账本处于恢复态时走故障放行。读取或解析计数失败返回 503。只有在健康账本读到不存在的计数键时取 0。新规则并发创建时，“规则不存在”的放行也要基于同一次规则读取。内部请求错误不能映射为业务缺头。

在插件配置中增加可选的顶层 `token_quota`。先分别解析两个功能的启用状态；旧配置省略新段时直接进入原来的并发入口。token 段的配置或初始化失败只禁用 token 检查。

单独启用 token 时也要建立独立超时恢复，不能依赖并发模块已启动续租定时器。共同的 `accepted_request_hosts` 范围在两种检查前匹配。

双启用时，每条流依次经过 `token_check → concurrent_acquire → finished`。token 回调、派发失败和独立看门狗超时都只能推进一次；进入并发阶段后忽略迟到的 token 拒绝，断流后忽略所有迟到决策。

明确的 token 拒绝结束本流，其他结果进入原有并发入口。token 使用自己的有界等待；开始 acquire 时按原配置重新计算其 deadline，原服务端 500 ms Redis 预算和网关看门狗继续生效。这样 token 超时后并发仍有完整的判定机会。

两阶段复用已冻结的 Envoy upstream cluster。并发阶段额外使用解析出的端口并处理租约。

## 4. Redis 编码及原子扣减

新并发键空间为 REDIS_KEY_PREFIX + `conn:v2:`，新 token 账本为 REDIS_KEY_PREFIX + `tq:v2:{tq}:`。旧键不读取、不迁移；清理旧键属于部署操作，不自动删除外部数据。每套独立部署必须使用独立前缀或 Redis 实例，token 前缀不得自带花括号。

D(s1,…,sn) 为逐段“四字节大端字节长度 + UTF-8 原字节”的 SHA-256 小写十六进制。R = D(service,api_key_hash)，U = D(user_id)，P 为 token 前缀。

| 键 | 类型与内容 |
| --- | --- |
| Prule:R | STRING，当前 Rule JSON，只有 service、api_key_hash、enabled、periods。 |
| Pused:R | HASH，field 为 U:十进制自然窗口起点，value 为非负 int64 十进制累计值。 |
| Pseen:observation_id | STRING，稳定结算指纹。重置和删除均保留。 |
| Pstate | STRING，ready 或恢复状态；缺失/非 ready 时业务准入故障放行，管理返回错误。 |

指纹为 D("charge-v2",service,api_key_hash,user_id,request_started_at_ms,input_tokens,output_tokens)。不包含规则配置或窗口，确保改时段后同一观察重放仍去重；相同 ID 的不同输入输出或身份为 conflict。

```text
Settle(observation, started, charge):
    校验身份、整数、开始时间；从 Redis 读取当前规则 JSON
    规则缺失/禁用/不覆盖 started → no_rule
    按最新规则和 started 计算东八区自然窗口
    扣减脚本：
        state != ready → unavailable
        seen 已存在 → 相同指纹 already_applied，否则 conflict
        当前规则 JSON 与读取值不同 → retry（有界重读，无内部版本）
        HGET used[R][U:window_start]，缺值为 0，错误类型报错
        用十进制字符串逐位相加，检查 int64 溢出
        HSET 累计值，SET 全局 seen 指纹
```

金额不通过 Lua 浮点或 cjson 数字改写；在任何写入前完成键类型和溢出检查。重置和删除与扣减使用同一个 Redis 原子执行边界。全用户重置 DEL used:R；指定用户重置删除该 Hash 内所有以 U: 开头的 field。清除不修改 seen，迟到且未入账的请求照常计入。

清除指定用户需要遍历该规则的字段，管理调用须设置超时并在容量验收时覆盖大规则。

## 5. Observer 实时路径和事件格式

Start 的 quota_identity 仅包含 api_key_hash、user_id；upstream_cluster 由两插件各自读取可信 Envoy 上下文。Observer 保存初始路由 Service 和请求开始时间，不提前解析规则。

服务端 usage 定稿时生成 quota_charge，字段只有 service、api_key_hash、user_id、input_tokens、output_tokens、resolution=pending_rule。

JSON 完整响应、SSE DONE、或收尾时已有完整无冲突用量均可触发有界异步队列，不等待 Doris。观察只提交一次；无有效身份或完整上报用量时不提交。两个 Wasm 的正文回调保持 Continue。

队列任务只含不可变身份和数值，不含正文、解析器或观察对象。每次实时结算及补扣均使用最新规则。没有 resolved 事件、冻结窗口、rule_revision、charge_digest 或开始阶段的规则预取。Doris 表结构、统计字段和批次回执不变；投递事件 Schema 同步移除旧版本、窗口和摘要字段。

## 6. 批次确认后补扣与失败指标

`quota_charge` 随 SQLite spool 或 Kafka 事件传递，仅用于补扣。构造 Doris 行前复制统计事件并移除该对象，使用移除后的事件计算 `payload_hash` 和 `event_json`。沿用已有表、列、迁移和批次回执。

- Observer 直写在 `Processor.Process` 成功或确认已有匹配回执后，从冻结批次提取结算明细，非阻塞入队，再进入原回收流程。
- Consumer 在 `Processor.Process` 成功后，从当前批次提取结算明细，非阻塞入队，再沿用原提交 offset 流程。
- 两种模式使用同一有界内存队列和独立 worker。任务按结算时最新规则和原请求开始时间确定窗口，复用实时扣减的 Redis 脚本及 `observation_id`。`applied`、`already_applied`、`no_rule` 为正常完成。
- 补扣 Redis 写入失败、超时、冲突、非法账本、队列满或接收端未配置时，按笔增加 `metering_quota_makeup_failures_total`。指标无用户、Key、观察 ID 标签。补扣失败不阻塞批次回收、位点提交或业务转发。
- 已完成补扣接力后的内存队列随进程退出而丢失。现有批次自然重放可再次触发补扣，Redis 去重保护已入账记录。持久账本恢复依赖 Redis 备份。

## 7. 交付及验证

开发执行完整 make test（含 race），构建 Wasm ABI。隔离 kind-kind 顺序运行并发专项和 coexistence --quota-management-only，后者分别验证 Doris 直写及 Kafka 模式；此选择器不等于完整 coexistence 热更新验收。

记录实际运行组、用例和失败点，测试结束删除本次创建的命名空间并保留诊断。用例清单见[测试手册](../../collection-testing.md)。

此版本不兼容旧管理客户端和旧账本，部署须先更新 Counter Service、Observer、Consumer，再配置新规则和启用新账本；网关侧并发租约调用协议继续使用原格式。每次生产升级仍须独立完成真实故障放行及生产容量验收。

## 8. 端到端测试用例

以下编号用于实现后的 E2E 验收。以现有 [Kubernetes E2E 手册](../../collection-testing.md#kubernetes-端到端测试)为基础扩展 `coexistence`，通过真实 Istio 网关向模型 fixture 发请求。

用真实 Counter Service、Redis、Observer 和 Doris 执行 token 配额链路。需要跑 Consumer 的用例另启真实 Kafka。

并发限流独立回归继续使用 `make k8s-test-rate-limiter`。

- 使用 `kind-kind`、Kubernetes 1.22.17、Istio 1.13.5 和 `istio/proxyv2:1.13.5`，每轮使用独立测试命名空间。用例独立建规则、用户和记录标识。普通用例先证明两个插件已加载、规则可命中、正常请求可入账；故障用例再注入故障。用前置鉴权 fixture 放行已登记的测试 Bearer，无需返回 Key ID。使用真实 Istio 路由选择上游。仅在核对统计归属独立性时使用 `service_lookup` fixture。
- 时段用例用测试专用时钟控制管理写入和网关流开始时间，统一用 UTC+08:00。通过 fixture 屏障控制响应、SSE 帧、Doris 回执和故障恢复顺序，按可观测状态有界轮询。需要证明“尚未发生”的断言在对应屏障保持关闭时检查，超时失败并保留诊断。
- 普通准入用例默认关闭并发限制，模型 fixture 正常返回 200。对本地 400/429 同时核对模型侧该请求的命中数为零。对故障放行核对模型确实收到请求、状态码及响应体完整返回、请求在对应超时预算内恢复。按请求关联标识定位事件，用 `observation_id` 对齐 Redis 去重记录及现有 Doris 统计事件，并核对写入端的补扣失败指标。
- 补扣矩阵中的“两种模式”分别运行 `--group coexistence --observer-output-mode doris` 和 `--group coexistence --observer-output-mode kafka`。直写不部署 Kafka 和 Consumer。Kafka 模式核对实际分区的 offset。收集响应、用量查询、账本、回执、租约与故障触发证据，逐编号记录结果。测试结束用 `kubectl --context kind-kind delete namespaces <本次创建的命名空间>` 清理，保留本地诊断。

### 管理 API 与规则生效

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-M01 | 无版本 CRUD 和分页 | 使用 service、api_key_hash、enabled、periods 完整写入，GET/DELETE 使用 query，分页读取 token 和并发列表。 | PUT 返回 200 status=ok；无 ETag/revision；列表为 configs/cursor，结束为字符串 0；两类列表隔离。 |
| TQ-M02 | 并发替换 | 不带条件头并发写入两份合法配置，再读回。 | 两次成功写入均为 200，读回完整的其中一份，不混合字段，不保存配置历史。 |
| TQ-M03 | 无效写入和旧接口拒绝 | 提交空 Key 摘要、缺失/空摘要、原始 api_key、非法 Service、token port、非法时段、整数越界、null、未知字段及重复键；调用旧路径。 | 非法请求 400，旧管理路径 404，错误对象为 error 字符串；原规则及累计值不变。 |
| TQ-M04 | 调额保留累计 | 已入账后只修改 max_tokens，包括降为零。 | 立即生效，窗口起点及累计值保留，剩余额度下限为 0。 |
| TQ-M05 | 改时段立即生效 | 活动流尚未结算时改变时段边界。 | 不等待旧窗口结束，迟到用量按最新时段表及请求开始时间定位窗口。 |
| TQ-M06 | 自然窗口和空档 | 时段内创建规则、跨午夜、全天和空档分别查询。 | 窗口使用东八区自然起点，空档 matched=false，不截断到配置创建时刻。 |
| TQ-M07 | 禁用、重新启用、删除重建 | 已入账及旧流并存时依次禁用、重新启用、删除并重建。 | 禁用不扣且保留累计，启用继续使用；删除清规则与累计，重建从零，尚未入账的旧请求可继续扣。 |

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
| TQ-R13 | 密钥轮换独立计数 | 用旧密钥在接近阈值时开启一条长流并暂扣响应。给新密钥的摘要配置独立规则，让同一用户用新密钥发请求，再释放旧流并重放旧事件。令客户查询对新旧密钥返回同一个统计 Key ID。 | 新摘要从自己的余额起算。旧流只增加旧摘要账户一次，最终旧账户返回 429，新账户仍按自身用量准入。Doris 顶层统计 `api_key_id` 一致，投递事件的配额摘要不同。 |

### 批次确认、补扣与失败指标

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-D01 | Doris 回执触发补扣 | 两种模式分别只阻断 Observer 到 Redis 的实时写入，保留检查和补扣连接。发送成功的模型响应，控制已有批次回执写入。 | 回执前用量不变；回执后内存补扣使账户精确增加。直写环境无 Kafka。Doris 的 schema 和事件形状与原格式一致。 |
| TQ-D02 | 批次自然重放 | 分别在回执可见前后重启写入端，复用原 SQLite 卷或消费组。针对消费进度已提交后内存任务丢失另设子例。 | 尚可重放的批次再次尝试补扣，同一观察只累加一次。进度已提交的内存任务没有数据库恢复入口。 |
| TQ-D03 | Redis 执行后丢失响应 | 确认 Redis 已执行脚本后丢弃响应，再重放同一冻结批次。 | 首次超时计入失败指标；重放返回已处理，Redis 保持一笔增量。 |
| TQ-D04 | 同 ID 不同明细与数值边界 | 从真实网关请求取得结算事件，重放同一观察 ID 的不同金额或不同账户明细。另以受控账本初值分别验证超过 2^53 的整数和累加超过 int64 上限。 | 冲突计入失败指标，两个账户合计只保留第一笔增量。大整数精确，溢出保持原 used 且不新增对应 seen，计入失败指标。 |
| TQ-D05 | 最新规则结算 | 暂停结算，修改时段后恢复实时或补扣。 | 以结算时当前规则、原请求时间定位窗口；规则禁用或不存在则 no_rule，无历史版本查询。 |
| TQ-D06 | 补扣失败与业务隔离 | 两种写入模式分别断开补扣 worker 到 Redis 的连接或填满内存队列，再让批次确认。 | `metering_quota_makeup_failures_total` 按失败笔数增加，批次回收或 offset 正常推进，业务继续转发。 |

### 依赖故障与真实业务转发

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-F01 | 账本故障 | 以已能拒绝的规则为基线，分别注入 Redis 不可用、配额规则数据损坏或已用量读取错误。恢复每项依赖后重试。另用鉴权拒绝的请求检查边界。 | 无法确认策略时业务正常转发，有对应故障记录；管理用量查询在账本不可用时返回 503。恢复后已知策略再次拒绝，前置鉴权的拒绝仍生效。 |
| TQ-F02 | Counter Service 响应故障与迟到回调 | 分别注入调用失败、非 200、未知决策、非法 JSON、超过截止时间才返回的 HTTP 200 `quota_exhausted` 决策，以及等待期间客户端断开。包含只启用 token 的部署。 | 被允许的请求各触发一次真实上游调用，返回完整响应。看门狗在预算内恢复，迟到决策不终止已转发的流。客户端断开后没有重复恢复、拒绝或租约泄漏。 |
| TQ-F03 | Observer 中断与已开始的流 | 先证明正常观察可入账，再在有余额时断开采集链路或使 Observer 不可用，分批发普通请求和长流。恢复 Observer 后再发新请求。 | 故障期间业务响应完整返回，保留用量未知或漏采的对应证据。恢复后新请求重新入账，已开始的流不因结算失败中断。 |
| TQ-F04 | 远程 Wasm 加载和初始化 | 真实 Istio 下基线验证策略拒绝后，切换到未缓存的不可下载制品或错误摘要，另测 token 段初始化失败。用冷启动网关验证未缓存制品故障，再注入已运行网关的配置更新，最后恢复正确配置。 | 冷启动故障时新工作负载经透传配置转发。热更新期间验证实际生效配置及上游命中，保留 ECDS ACK/NACK 和配置快照。token 段初始化失败时并发仍可按原规则拒绝。修复后用明确的用量阈值验证 token 策略重新生效。 |

### 并发兼容验收

此处兼容仅指业务侧租约协议和双策略协作；旧管理接口、旧 Redis 规则不兼容。

| 编号 | 场景 | 前置条件及操作 | 通过条件 |
| --- | --- | --- | --- |
| TQ-C01 | 管理接口不兼容升级 | 调用旧路径及明文 Key 格式；新键空间为空时查询新接口。 | 旧路径拒绝，新管理格式必须传摘要，旧规则及累计值不迁移。 |
| TQ-C02 | 新插件加载旧配置 | 分别接旧、新 Counter Service。省略 token 段，停用 token 账本和 Observer，再发起可触发并发阈值的流。 | token 检查调用数为 0；并发按原格式执行 acquire、renew、release，原超时及自定义拒绝响应生效。 |
| TQ-C03 | 新插件双启用、接旧 Counter Service | 模拟滚动升级或回滚，请求命中旧实例的 token 路由 404；分别用空池和已满池发送请求。 | 404 仅跳过 token 检查，原格式 acquire 各发一次；空池转发，满池仍按旧策略拒绝。 |
| TQ-C04 | 双策略顺序及故障隔离 | 双启用。分别触发缺少 `user-id`、token 已耗尽、token 有余额但并发槽满，以及没有有效 Bearer 且共享并发槽已满。再注入 token 超时及迟到拒绝、并发依赖故障。 | token 明确拒绝的请求没有 acquire 调用。token 429 正文为 `Token quota exceeded`，默认并发 429 正文为 `Concurrent request limit exceeded`，自定义并发消息仍可生效。无有效 Bearer 时跳过 token 检查，仍按共享并发槽判定。token 故障时并发有完整判定机会；并发故障时已通过 token 检查的请求转发，已取得租约正常释放。 |
| TQ-C05 | 存储隔离 | 更新或删除 token 规则，同时保持一个已签发的新布局并发租约。 | token 操作不更改并发配置或租约；lease_id 可续约、释放。 |
| TQ-C06 | 共用摘要、独立管理 | 同一摘要写入 conn-quota 和 token-quota，分别修改并列表查询。 | 各自列表及累计值隔离；并发含 port，token 拒绝 port；缺少并发共享规则不影响 token 创建。 |

并发兼容用例复用[并发管理契约测试](../../../internal/counterservice/handler/config_contract_test.go)和[并发依赖故障测试](../../../internal/counterservice/handler/acquire_fail_open_test.go)的断言。

加载及故障放行结果需记录已覆盖的故障阶段，并注明 Envoy 宿主故障等未覆盖边界。

### 新增管理验收

| 场景 | 断言 |
| --- | --- |
| 指定用户重置 | 该用户所有窗口清零，其他用户不变，规则保留。 |
| 全用户重置 | 省略 user_id 清全部用户及窗口；显式空字符串/null 返回 400。 |
| 重置及迟到用量 | 已入账事件的补扣不恢复已清值；尚未入账的旧请求继续扣减，不设置重置截止时间。 |
| 并发占用查询 | 独立池与共享池单独查；过期 ZSET 残留不计入；禁用、空档、缺规则仍返回真实占用，容量字段为 null。 |
