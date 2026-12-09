# Istio 端到端测试用例清单

用例名称与 [测试脚本](../scripts/k8s_e2e.py) 写入 `results.json` 和 `report.md` 的名称一致。每行对应一项报告记录，表中列出测试场景和预期断言。环境准备、镜像构建和执行命令见 [本地 Kubernetes E2E](k8s-e2e.md)。

## 执行模式与用例数量

| 模式 | 未提供 `--fault-wasm` | 提供 `--fault-wasm` |
| --- | ---: | ---: |
| `--rate-limiter-only`，限流专项 | 66 | 69 |
| 省略 `--rate-limiter-only`，包含已废弃的统计用例 | 73 | 76 |
| `--loading-only`，仅执行加载故障和环境检查 | 11 | 14 |

用例数按完整执行至清理计算，含原有资源配置检查。环境异常时，报告可能提前结束并写入异常记录。

套件复用本地 Istio，在隔离命名空间运行两个测试网关副本、Counter Service、Redis 和模拟 HTTP/SSE 上游。启动和加载故障恢复阶段均通过真实租约占满额度，确认两个副本返回 HTTP 429，以验证限流已生效。

## Counter Service 配置与租约（12 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `CS-服务配置CRUD` | 按命名空间、Service、端口和 API Key 创建、查询、更新和删除规则。查询含 Key 的 SHA256 摘要，省略明文和 `domain`，更新后返回新的 `periods`，删除后查询返回 404。 |
| `CS-服务规则导入脚本` | 输入先列独立规则、后列共享规则的 JSON。导入成功且查询到正确额度，非法更新失败退出并保留原配置，两次执行均无明文 Key 输出。 |
| `CS-分页列表` | 空结果返回 `configs: []`。写入 15 条规则后用 `limit=2` 按游标翻页，收齐全部 Service 和端口，响应省略明文 Key 和 `domain`。 |
| `CS-新契约输入校验` | 裸服务名、FQDN、通配服务名、非法端口、`enabled: null`、旧 `domain` 字段或查询参数，以及试图覆盖上游身份的 `acquire` 请求均返回 400。 |
| `CS-规则优先级与独立额度池` | 已知 Key 先取得独立槽，再借用共享槽。共享槽占满时，空 Key 和未知 Key 被拒绝，禁用独立规则和释放原独立租约均不改变共享池占用。无规则或全部禁用时直接放行，重复释放返回 `released: false`。 |
| `CS-TTL续约释放` | 续约后，租约在原 TTL 过去后仍占槽。释放后的租约无法续约，过期租约可由下一次申请回收。 |
| `CS-无法识别目标放行` | `PassthroughCluster`、`BlackHoleCluster`、外部域名和其他集群域的目标均返回 HTTP 200 和 `{"allowed": true}`，无租约。 |
| `CS-分时规则校验与共享前置` | 缺少共享配置时写入独立规则返回 HTTP 400 和约定错误。禁用的共享配置满足前置条件。全天零额度查询返回 `periods`，跨午夜的相邻窗口可写入。12 种非法更新均返回 400 并保留原配置。存在独立规则时删除共享配置返回 409。 |
| `CS-共享删除与独立写入竞态` | 在真实 Redis 上执行 20 轮并发写删。独立规则写入成功时，共享规则删除返回 409，两条规则都存在。共享规则删除成功时，独立规则写入返回 400，两条规则都不存在。 |
| `CS-并发申请独立与共享槽` | 同时发出 40 次申请，包含两个已配置独立额度的 Key 和空 Key。恰好获得 7 个不同租约，两个独立池各占 1 个槽，共享池占 5 个槽，其余申请收到策略拒绝。 |
| `CS-最大整数额度往返` | 写入 64 位有符号整数最大值，配置查询和经过 Redis Lua 的申请响应均完整返回该值。 |
| `CS-重复续约与释放竞态` | 使用更短 TTL 重复续约后，真实 Redis 中的租约仍保留延长后的期限。执行 10 轮并发续约与释放，确认 Redis 租约指针和槽位均已清除，后续续约返回 `lease_not_found`。 |

## 网关路由与并发策略（14 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `GW-真实路由目标与短名FQDN` | 分别通过 Service 短名和 FQDN 路由访问业务。两次请求均成功，调用记录中的 `upstream_cluster` 符合实际路由，Counter Service 均创建租约。 |
| `GW-跨域名共享及长请求续约` | 副本 0 上的 SSE 占槽超过初始 TTL，观察到至少两次续约且租约仍有效。副本 1 上访问同一服务端口的另一域名返回 429，流结束后恢复到 200。 |
| `GW-服务端口默认额度` | 无认证头的 SSE 占用共享槽后，错误格式的认证头和未知 Key 返回 429，配置了独立槽的 Key 仍可成功访问。 |
| `GW-独立槽满后借用共享槽` | 预先占满独立槽，SSE 借用同一端口的共享槽且只占一个槽。两池均满时，相同 Key 和空 Key 均返回 429，共享槽释放后恢复。 |
| `GW-东八区跨午夜分时边界` | 在测试 Counter Service 中设置策略时钟，从网关验证共享窗口 `22:00–02:00` 的起点、午夜前后、独立窗口起点、共享上限归零的终点及窗口外行为。采集请求状态和真实 `acquire` 响应。 |
| `GW-时段降额后原槽续约` | 两个 SSE 分别占用独立槽和共享槽。共享上限从 2 降为 0 后，新同 Key 和空 Key 请求返回 429。两个旧租约在切换后各完成至少四次续约，仍指向原池，响应都传输至 `[DONE]`，随后释放槽位。 |
| `GW-启动孤立规则告警与补齐恢复` | 向测试 Redis 写入三条异常规则，重启 Counter Service，检查日志包含服务、端口、Key 哈希和各自原因。缺少共享配置的独立规则先放行且不创建租约。补齐共享配置后，新请求立即占独立槽，下一请求返回 429。 |
| `GW-单连接HTTP2并发流` | `nghttp` 在同一连接上发出四个 HTTP/2 流。轮询 Redis 观察到两个独立槽和一个共享槽在用。帧记录显示三个 200 和一个 429，流结束后两个池均清空。 |
| `GW-服务命名空间端口隔离` | 主服务规则占满后，其他 Service、其他命名空间的同名 Service、同一 Service 的其他端口仍可申请租约。Service port 8081 转到 targetPort 8080 时按 8081 计数。 |
| `GW-subset及加权路由` | 分别采样 subset 和跨 Service 加权路由，调用记录覆盖各实际选中的目标且均创建租约。占满公共服务池后，对两个 subset 的加权路由请求均返回 429。 |
| `GW-服务规则热更新` | 在已有 SSE 持续占槽时将上限从 1 提升至 2，另一副本的新请求由 429 变为 200，原流正常结束。删除独立规则后请求放行。 |
| `GW-损坏规则fail-open` | 逐一删除或写坏 Redis 中的 `enabled`、`periods`，共 10 种场景。Counter Service 返回 500 和 `invalid_config`，业务返回 200，独立池和共享池均无租约。 |
| `GW-无上游路由目标放行` | 访问没有匹配路由的 Host，保留网关 404，调用记录中没有 `acquire`。 |
| `GW-上游错误原样透传` | `acquire` 明确允许后，模拟上游返回 429、500 或 503。网关原样返回相应状态码和业务错误体。 |

## Host 前置过滤（6 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `FILTER-省略列表保持调用` | 省略 `domains` 后，占满服务端口额度，两个副本对有路由的测试 Host 均返回 429。 |
| `FILTER-空列表保持调用` | 设置 `domains: []`，同样验证两个副本均执行服务端口限流并返回 429。 |
| `FILTER-匹配Host进入服务限流` | 精确 Host、带大写和端口的 Host、单级和多级通配子域均命中。两个副本共返回 8 次 429，并记录 8 次携带真实 `upstream_cluster` 的 `acquire` 调用。 |
| `FILTER-未命中零限流调用` | 占满额度后，从两个副本访问有路由的未匹配 Host、通配根域和相似后缀域名，6 次请求均到达上游并返回 200，`acquire`、`renew`、`release` 调用均为零。 |
| `FILTER-匹配域名共享额度` | 精确 Host 上的 SSE 占满额度，另一副本上命中通配规则的 Host 返回 429。原流正常结束，释放后请求恢复到 200。 |
| `FILTER-非法配置故障放行` | 应用非法匹配项 `*.`，确认即使额度已满，两个副本仍返回 200，且未发送 `acquire`。 |

## Counter Service 调用故障与 Redis 停机（23 项）

### 申请租约 `/acquire`（13 项）

每种故障独立注入，预期请求到达模拟业务上游并返回 HTTP 200，限流池无新增租约。

| 用例名称 | 故障场景 |
| --- | --- |
| `FAULT-acquire-503` | 返回 HTTP 503。 |
| `FAULT-acquire-500` | 返回 HTTP 500。 |
| `FAULT-acquire-invalid` | 返回 HTTP 200 和非法 JSON。 |
| `FAULT-acquire-timeout` | 响应延迟 2 秒，超过插件的 800 ms 调用超时。 |
| `FAULT-acquire-empty` | 返回 HTTP 200 和空响应体。 |
| `FAULT-acquire-null` | 返回 HTTP 200 和 JSON `null`。 |
| `FAULT-acquire-missing_allowed` | 返回 HTTP 200 和缺少 `allowed` 的空对象。 |
| `FAULT-acquire-unknown_denial` | 返回 HTTP 200、`allowed: false` 和未知原因 `unknown`。 |
| `FAULT-acquire-internal_error` | 返回 HTTP 200、`allowed: false` 和 `internal_error`。 |
| `FAULT-acquire-invalid_config` | 返回 HTTP 200、`allowed: false` 和 `invalid_config`。 |
| `FAULT-acquire-api_key_disabled` | 返回 HTTP 200、`allowed: false` 和旧原因 `api_key_disabled`。 |
| `FAULT-acquire-config_not_found` | 返回 HTTP 200、`allowed: false` 和旧原因 `config_not_found`。 |
| `FAULT-acquire-oversize` | 返回 HTTP 200 和超过 64 KiB 的响应体。 |

### 释放与续约（6 项）

释放故障用例要求业务返回 200，租约指针到期后，下一次申请可清理旧槽位并取得租约。续约故障用例还要求原 SSE 正常传输至 `[DONE]`，并验证旧租约指针已过期。

| 用例名称 | 故障场景 |
| --- | --- |
| `FAULT-release-503` | `/release` 返回 HTTP 503。 |
| `FAULT-release-invalid` | `/release` 返回 HTTP 200 和非法 JSON。 |
| `FAULT-release-timeout` | `/release` 响应延迟 2 秒，触发调用超时。 |
| `FAULT-renew-503` | `/renew` 持续返回 HTTP 503。 |
| `FAULT-renew-invalid` | `/renew` 持续返回 HTTP 200 和非法 JSON。 |
| `FAULT-renew-missing` | `/renew` 持续返回 HTTP 200、`renewed: false` 和 `lease_not_found`。 |

### Redis 停机与恢复（4 项）

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `FAULT-Redis停机CounterService响应` | 等待隔离 Redis Pod 完全退出后直调 `/acquire`，耗时低于 800 ms，返回 HTTP 503、`allowed: false` 和 `redis_unavailable`。 |
| `FAULT-Redis停机网关放行` | 通过网关发起请求。调用记录确认 `/acquire` 返回 503 和 `redis_unavailable`，业务请求到达上游并返回 200。 |
| `FAULT-Redis不可用时冷启动下载服务` | Redis 停机期间重启 Counter Service，下载 Wasm 返回 200，内容与本地制品逐字节一致，网关仍返回业务 200。 |
| `FAULT-故障恢复` | 重启 Redis 并重建规则后，网关业务请求返回 200，等待限流池清空。 |

## Wasm 加载、初始化与运行故障（10 项，另有 3 项需要故障 Wasm）

配置切换用例请求两个网关副本，预期业务请求均到达上游并返回 HTTP 200，切换期间的流量采样无连接异常或非 200 响应。带故障 Wasm 的三项额外检查日志标记，确认执行到了对应的初始化或回调路径。

| 用例名称 | 故障场景 | 执行条件 |
| --- | --- | --- |
| `FAULT-load-missing_cluster` | Wasm 下载指向不存在的 Envoy Cluster。 | 所有模式 |
| `FAULT-load-connection_refused` | Wasm 下载连接被拒绝。 | 所有模式 |
| `FAULT-load-dns_failure` | Wasm 下载目标域名无法解析。 | 所有模式 |
| `FAULT-load-bad_sha` | 配置的 SHA256 摘要与下载内容不符。 | 所有模式 |
| `FAULT-load-http_404` | Wasm 下载路径返回 HTTP 404。 | 所有模式 |
| `FAULT-load-http_timeout` | 下载响应延迟 2 秒，超过 100 ms 下载超时。 | 所有模式 |
| `FAULT-load-invalid_module` | 下载内容通过摘要校验，但并非有效 Wasm 模块。 | 所有模式 |
| `FAULT-load-invalid_config` | 插件收到无法解析的业务配置。 | 所有模式 |
| `FAULT-load-missing_runtime` | 插件指定的 Wasm runtime 不存在。 | 所有模式 |
| `FAULT-load-fail_config` | 故障 Wasm 的插件初始化回调返回失败。 | `--fault-wasm` |
| `FAULT-load-trap_request` | 故障 Wasm 在请求头回调触发 trap。 | `--fault-wasm` |
| `FAULT-load-trap_response` | 故障 Wasm 在响应体回调触发 trap。 | `--fault-wasm` |
| `FAULT-load-冷启动无下载源` | 保持 Wasm 下载 Cluster 不存在并重启网关。新网关就绪后，两个副本均能透传业务。 | 所有模式 |

## 已废弃 token-stats 的保留用例（7 项）

省略 `--rate-limiter-only` 且省略 `--loading-only` 时执行。

| 用例名称 | 场景和预期断言 |
| --- | --- |
| `MET-非流式usage及原生标签` | 非流式业务响应返回 200，按 `domain` 和 `uid` 标签查询到 prompt token 增加 11、completion token 增加 7。 |
| `MET-SSE注入与统计` | 模拟上游收到 `stream_options.include_usage=true`，旧 `Content-Length` 已移除，prompt token 指标增加 11。 |
| `MET-合法SSE不误报错误` | 合法 SSE 的每个数据帧可解析并传输至 `[DONE]`，解析错误计数保持原值。 |
| `MET-SSE非法帧` | 插入一帧非法数据，业务仍返回 200 并传输至 `[DONE]`，解析错误计数增加 1。 |
| `MET-无效uid旁路统计` | 使用非 JWT 的 Bearer Key 发起 SSE，业务返回 200，上游请求没有注入 `stream_options`，被检查的 token 指标保持原值。 |
| `MET-指标基数溢出` | 指标 Key 上限设为 8，发送 24 个不同 UID 的请求，业务均返回 200，超额样本使 `__other__` 的 prompt token 计数增加。 |
| `FAULT-统计体积超限放行` | 业务返回含 2 MiB 填充字段的 JSON，检查 HTTP 200 和完整字段长度。 |

## 环境检查与异常记录

| 报告名称 | 场景和预期断言 |
| --- | --- |
| `ENV-原有资源配置保持` | 收尾时对比测试前后的 Deployment、EnvoyFilter 和 ConfigMap 快照，检查原有资源的配置与副本数一致。计入所有模式的常规用例数。 |
| `ENV-执行异常` | 准备、执行或收集证据过程中抛出异常时写入的失败记录。 |
| `ENV-清理异常` | 收尾阶段抛出异常时写入的失败记录。 |
