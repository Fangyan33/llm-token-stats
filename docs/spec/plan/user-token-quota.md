# 按用户、API Key 和业务 Service 限制 token 用量

## 1. 配额规则

按[功能规格](../user-token-quota.md)实现，状态为拟实现。

建议给 Counter Service 增加独立的 token 规则管理接口。例如在 `/token-quotas/{provider_id}/{service_id}/{api_key_id}` 上用 GET 查询、PUT 整条更新、DELETE 停用并保留历史。更新使用版本条件，防止并发编辑互相覆盖。下面的规则为白天和夜间分别设置额度。

```yaml
provider_id: provider-1
service_id: service-1
api_key_id: key-1
periods:
  - start: "09:00"
    end: "18:00"
    max_tokens: 100000
  - start: "18:00"
    end: "09:00"
    max_tokens: 200000
```

配置校验和规则版本管理遵循[配额和时间窗](../user-token-quota.md#配额和时间窗)。

## 2. 网关准入

业务流经前置鉴权、限流插件、模型服务。建议在仓库内的并发限流插件和 Counter Service 扩展准入，让原有并发策略与 token 策略都能生效。采集插件继续有界旁路观察。

1. 从前置鉴权的可信结果读取稳定的 `api_key_id`；`user-id` 取同名请求头，信任调用方提供的值。上线前核实鉴权元数据的实际字段路径。配额身份只传这两项，客户端提交的同名 Key ID 头不能覆盖鉴权结果。
2. Counter Service 使用现有路由上下文中的规范 Host、本地配置的集群和部署环境调用 `service_lookup`，取得业务 `provider_id`、`service_id`。网关观测消息继续使用已有的 authority 和请求时间。准入和观察必须使用同一个网关请求开始时间，例如从 Envoy 的流开始时间读取并统一换算毫秒，避免两个过滤器分别取当前时间时跨过 18:00。
3. 准入调用有到期时间。超时、连接失败及异常回包均有界恢复转发，鉴权组件的访问控制决定继续生效。

准入判定及故障边界按[准入规则](../user-token-quota.md#准入规则)执行。

建议给插件提供内部 `POST /token-quotas/check`，返回 `allow`、`missing_user_id` 或 `quota_exhausted`。后两项分别映射 400 和 429，未知响应按故障放行。规则匹配、读取有效额度和比较用户已用量要取得一致的 Redis 状态，避免调额后继续使用进程缓存中的旧上限。网关超时后忽略迟到的拒绝回包。合法性与用户目录均不参与检查；如果已携带的身份因内部传输限制无法读取，按依赖故障处理，不能误报为缺头。

Counter Service 与 Observer 分别使用 `service_lookup`。网关不传 Provider、Service、窗口、规则版本或准入凭据。两次查询之间 Host 改指其他 Service 时，接受结算按 Observer 查询结果归属。身份与规则查询故障导致准入放行后，若 Observer 能独立确认请求开始时有匹配规则且有完整用户身份，实际用量仍可入账。

## 3. Observer 实时扣减

在观察协议的 `Start` 用新字段号增加可选的配额身份子消息，只包含鉴权返回的 `api_key_id` 和原始 `user-id`。这样可以与原有可配置候选头、`customer_lookup` 的统计口径共存。勿复用 Protobuf 已保留的字段号或名称。Observer 复用本次观察的 Service 归属查询，并按请求开始时间查规则历史。实际用量不依赖请求体采集、tokenizer 或客户名称查询成功。

定稿时点及 SSE 候选选择遵循[结算与恢复](../user-token-quota.md#结算与恢复)。

用量为上报的输入加输出，检查非负和整数溢出，不额外叠加缓存、推理等明细，不使用请求输入估算。Observer 在本次观测内冻结唯一结算明细，包括 `observation_id`、两个身份 ID、Provider、Service、窗口起止、请求起始毫秒、输入和输出。用途为实时扣减与 Doris 补扣。usage 已定稿、身份稍后才就绪时，在两者齐备的时刻立即提交。若规则服务暂不可用，已取得的身份与用量随事件保存为待解析状态，补扣时用历史规则解析；无法确定 Service 身份则记为未知，不猜测账户。

提交使用固定数量协程和有界队列，单笔就绪即可异步发 Redis，不等攒批、Kafka、Doris 或业务响应。队列满、Redis 超时或 Observer 重启时允许实时尝试落空，后续由 Doris 已入库的数据补扣。针对断流使用专门的配额资格判断；原有统计字段 `usage_eligible` 还考虑观察完整性，直接用它过滤会漏掉已确认应扣的断流请求。

## 4. Redis 账户及幂等

准入读取共享 Redis 账户的已用整数，Observer 和补扣执行器调用同一个扣减脚本。账户键编码需区分字段边界，可对规范编码的元组计算摘要；原始 Bearer 不进入 Redis。脚本输入为账户、`observation_id`、结算明细摘要和用量。

1. 若已有该观察的同摘要记录，返回“已处理”。同 ID 对应不同明细时返回冲突并告警，不再扣第二笔。
2. 首次提交，预检键类型、现有计数和整数相加上界，再原子增加已用量并写入去重记录。支持超过窗口限额的实际计数。避免用 Lua 浮点数转换大整数，并处理 Redis 脚本出错不会回滚此前写入的行为。
3. 计数和去重在同一 Redis 原子执行范围。首版建议使用同一主分片，若部署为 Redis Cluster，相关键必须同槽；上线前用实测确认该分片的吞吐与内存余量。Redis 重启须保留计数和去重记录。丢失持久化数据时，进入故障放行并从 Doris 结算明细重建后恢复准入计数。
4. 已关闭窗口的晚到扣减仍归原窗口。不得只给去重键设置一个短于补扣或重放时间的 TTL。首版按窗口保留计数和去重状态，等待该窗口的补扣完成且重放范围封存后统一归档；未建立可验证的封存边界前保留记录，并按实际事件量做容量验收。

## 5. Doris 成功后的补扣

建议使用持久化 Doris 待扣明细和完成回执，让 Observer 直写与 Kafka → Consumer → Doris 共用同一个后台补扣执行器。执行器可以部署为独立进程，输入只有 Doris 已确认的数据。建议实现顺序如下。

1. 扩展 `usage_observed` 及 Doris 明细，保存 Observer 冻结的配额结算数据。历史事件缺少配额字段时直接跳过。保留已有统计身份和汇总语义。在共享的批处理逻辑中，随有效用量行写稳定的待扣明细，关联对应批次回执键；直接写入和 Kafka 写入分别沿用本身的批次身份。同一批重放使用相同明细键。
2. **先写待扣明细，最后写批次可见回执。** 两者均确认可见后才允许回收直写 SQLite 批次或提交 Kafka offset。后台只读取同时具有待扣明细和可见批次回执的行。这样进程在写明细后、写回执前崩溃时，原批次可重放；写完回执后崩溃时，待扣行已经持久化，直写恢复分支即使跳过整个批处理仍可补扣。
3. 回执可见后立即唤醒补扣执行器；另行周期扫描所有已确认、未完成的明细，覆盖通知丢失、批次乱序和进程重启。不可仅按请求时间维护单向游标。已有确定窗口的明细原样重放；待解析的明细按请求开始时间查有效历史规则，冻结解析结果后再提交 Redis。
4. Redis 返回“本次已扣”或“已处理”后持久化完成回执。Redis 不可用时退避重试，不占住 Doris 批处理或 offset 提交。扣减后写完成回执前崩溃时，重放由 Redis 去重。冲突明细隔离并告警，避免无休止重试。若实时扣减与 Doris 持久化均未成功，该请求可能漏扣。

## 6. 交付顺序与验收

| 阶段 | 实施范围及验收条件 |
| --- | --- |
| 规则、身份与计数 | 在 Counter Service 实现规则管理、历史窗口解析、Redis 脚本和准入接口。验证共享 Key 的两个用户、同用户不同 Key/Service/Provider、时段空档、额度 0、跨夜、立即调额及延后改时段。 |
| 观察与入库 | 升级 Doris 表和事件读端，再升级 Observer、两种 Doris 写入端与网关插件。更新 Protobuf、Schema、规范样例及配置模板。验证旧插件/旧事件可读；新配额身份独立于旧统计身份。 |
| 实时与补扣 | 模拟 JSON、SSE 在 `[DONE]` 后保持连接、断流有/无完整 usage、重复与冲突。验证多帧 usage 值不同取最后一帧，以及最后一帧内部冲突时不扣减。冻结 Doris 刷盘，验证仅靠 Observer 直写 Redis，后续请求即可 429。停 Kafka，在 Doris 直写模式强制实时扣减失败，再验证入库后自动补扣。两种输出模式均验证扣减只发生一次。 |
| 故障与并发 | 注入 Redis 已执行但回包丢失、批次回执前后崩溃、补扣执行器重启和双副本竞争。验证跨窗补扣、并发在途超额、明确策略的 400/429、依赖故障以及远程 Wasm 加载失败时实际转发。 |
| 上线 | 先启用结算与观测，再选一个 Key + Service 在明确的新窗口开始执行限额。监控准入结果、故障放行、用量定稿到 Redis 成功的延迟、实时队列丢弃、待补条数和最老年龄、重复与冲突。关闭准入应立即恢复转发，已入库待扣继续处理。 |

开发时在根目录执行完整 `make test`，网关改动包含 Wasm ABI 和相关 Kubernetes 故障 E2E。测试结束清理本次创建的命名空间。验收报告区分源码验证、隔离集群实测及生产容量测试。

### 现有代码落点

- [观察协议](../../../api/observation/v1/observation.proto)、[身份解析](../../../internal/observation/lookup.go)、[响应观察](../../../internal/observation/server.go)、[JSON/SSE 解析](../../../internal/adapters/chatcompletions/parser.go)
- [Doris 共用批处理](../../../internal/consumer/processor.go)、[Observer 直写恢复](../../../internal/producer/direct.go)、[Consumer 提交进度](../../../internal/ingestworker/batching.go)
- [并发限流过滤器](../../../components/rate-limiter/rate-limiter/internal/plugin/)和 [Counter Service](../../../components/rate-limiter/rate-limiter/internal/counter-service/) 分别负责准入过滤器和规则服务；现有 Kubernetes Service 并发规则与业务 Service 的 token 规则可独立配置。
