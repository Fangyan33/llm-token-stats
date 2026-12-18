# 用户 Token 配额验证

**定向验证已有结果，完整的双插件故障测试仍未通过。** 本次使用本地 `kind-kind` 集群和 Istio `proxyv2:1.13.5`。下表按投递模式列出检查结果，规则、数据流和配置见[功能规格](../spec/user-token-quota.md)和[实施计划](../spec/plan/user-token-quota.md)。

| 范围 | 实测结果 |
| --- | --- |
| 本地契约、单测和竞态检测 | `make test` 通过，包含 Doris 行内容一致性、Redis 去重及补扣失败指标。 |
| 两个网关 Wasm | `make wasm` 的 ABI 检查通过。 |
| Kafka 模式定向网关验证 | 缺少用户身份返回 400。同一用户请求成功后 Redis 增加 14 token，随后经另一网关返回 429，另一用户请求成功。Doris 中该统计事件的 `event_json` 未携带配额明细。Consumer 的补扣失败计数在此轮为 4。 |
| Kafka 模式 `coexistence` | 完整组未通过。已记录前九个场景通过，Observer 停机后的首个预期 429 请求超时。随后查看到两个测试网关重启，Envoy 日志包含 SIGSEGV。Kafka 定向结果来自故障后的独立请求验证。 |
| Doris 直写模式定向网关验证 | 2026-12-11 在未部署 Kafka 和 Consumer 的命名空间实测。缺少用户身份返回 400，实际用量增加 14 token，同用户跨网关返回 429，另一用户返回 200。Doris 统计事件未携带配额明细。 |
| Doris 直写模式 Redis 故障 | 将测试 Redis 缩容至零。业务返回上游 HTTP 200 和响应体，原有 Doris 统计事件继续可见，Observer 的 `metering_quota_makeup_failures_total` 从 0 增至 1。 |
| Doris 直写模式 `coexistence` | 前五个场景通过，Observer 滚动更新期间的网关配置刷新阶段未完成。两个测试网关各重启一次，诊断日志记录 Envoy SIGSEGV。随后在恢复的网关中运行上述定向场景。测试脚本将 Observer 的 Redis 环境配置前移至加载采集过滤器之前，此顺序尚待完整组复测。 |

Kafka 模式诊断位于 `.tmp/k8s-collection/kind-kind/metering-wasm-quota-no-db/17a915fba643/`，定向结果保存在 `/tmp/llm-quota-smoke.log`。验收范围为隔离环境中的指定场景。

Doris 直写诊断位于 `.tmp/k8s-collection/kind-kind/metering-wasm-quota-direct-1211/9f68e0aeb726/`，定向结果保存在 `/tmp/llm-quota-direct-smoke-1211.log` 和 `/tmp/llm-quota-direct-failure-1211.log`。两个测试命名空间均已清理。

## 2026-12-11 用户请求头候选数组

限流准入、采集元数据和配额扣费统一使用 `user_id_header`。验证环境仍为本地 `kind-kind`、Kubernetes 1.22.17、Istio `proxyv2:1.13.5`，使用真实 Counter Service、Redis、Observer、Kafka、Consumer 和 Doris。

| 范围 | 结果与边界 |
| --- | --- |
| 完整 `make test` | 通过：139 项 Python 测试、根模块与两个 Wasm 模块的 Go 单测及竞态检测。覆盖默认和空数组、非法配置、候选顺序、重复头、UTF-8、空白、控制字符、字节长度和原值保留，以及采集和扣费身份一致性。 |
| `make k8s-test` 的构建阶段 | 两个 Wasm ABI 检查及 SDK host buffer ownership 检查通过。 |
| `coexistence` 整组，两轮 | 均未通过。首轮前五个场景通过，重跑前四个场景通过；两轮各有一个测试网关在配置更新期间发生 SIGSEGV 并重启，previous 日志均包含 `Envoy::Filter::FilterConfigSubscription::onConfigUpdate()`。整组未走到新增用户头场景，不算完整 E2E 通过。未证明宿主崩溃根因，未在本次修改中修复。 |
| 独立定向实测，19 项 | 全部通过。配置在网关冷启动前加载；验证优先候选、缺失/空白/超长/重复头回退、未配置头不回退、缺身份 400、实际扣费与跨副本 429，以及默认配置和显式空数组。逐请求核对模型上游请求次数、响应标记及 Doris 用户和用量字段；Alice 增加 14 token，次选和旧头用户均未扣费。 |
| 定向故障和恢复 | Counter Service、Redis 分别停机时业务到达模型并返回 200，采集事件仍在 Doris 可见；依赖恢复后耗尽用户返回 429。`user_id_header: null` 冷启动时两个网关均透传 200，恢复合法配置并冷启动后均返回 429。 |
| 定向运行状态 | 各轮新建网关 Pod 的 `restartCount` 均为 0；测试主动缩容并冷启动，不作为热更新成功证明。既有 `istio-system` 网关身份及重启次数前后相同。宿主读头错误与 VM/Envoy 原生故障未由这 19 项定向用例覆盖；热更新宿主崩溃记录独立保留。 |

整组命令为 `make k8s-test K8S_TEST_ARGS='--context kind-kind --group coexistence --namespace metering-wasm-user-id-1211'`；重跑使用相同选择器的 `python3 scripts/k8s_collection.py test`。

两轮诊断分别位于 `.tmp/k8s-collection/kind-kind/metering-wasm-user-id-1211/d3796b7b295f/` 和 `495ef95aae4f/`，各有 `gateway-previous.log` 保存崩溃栈。

定向运行脚本、日志和逐项结果保存在第二轮诊断的 `targeted-user-id/run.py`、`run.log` 和 `results.json`。这是整组失败后的独立验证，未修改整组失败状态；配置恢复使用冷启动，不代表原地升级或生产验收通过。

验证后执行 `kubectl --context kind-kind delete namespaces metering-wasm-user-id-1211`，保留本地诊断。

## 2026-12-11 配额管理 API 风格统一

本轮实现 `/conn-quota`、`/conn-quotas`、`/token-quota`、`/token-quotas` 及两类 usage 接口、token reset 接口。

管理输入统一为 `api_key_hash`；token 禁止空 Key 摘要和端口字段；不再使用 ETag、配置版本或历史时间线。新键空间不读取旧规则和累计值。接口及生效规则见[规格](../spec/user-token-quota.md#管理-api)。

| 范围 | 结果及边界 |
| --- | --- |
| 完整 `make test` | 串行执行通过：139 项 Python 测试、根模块与两个 Wasm 模块的 Go 单测及竞态检测。覆盖新 CRUD、空 Key/未知字段、窗口修改、禁用保留累计、重置后迟到扣减、去重、删除重建和旧存储隔离。高负载下曾中断一轮并行执行，未将中断轮计为通过。 |
| 构建与 ABI | 最终 `make build` 通过；两个 Wasm ABI、SDK host buffer ownership 检查通过。Schema 同步删除旧配额版本及冻结窗口字段；Doris 表结构不变。 |
| 真实 Redis 组件 | 使用独立 `redis:8.6.1`，`TestQuotaManagementRealRedis` 三个子用例全部通过，耗时 3.19 秒。真实 HTTP + Redis Lua 验证独立/共享槽位、禁用占用、跨端口 token 准入、单用户/全用户重置、晚到用量、去重、删除重建、`2^53+1` 精度、int64 溢出和恢复态 503。测试实例与独立前缀已清理。它不等同于 Kubernetes 或真实 Envoy 验收。 |
| 并发完整 Istio 首轮 | 73 PASS、1 FAIL。新增槽位查询通过；该用例遗留规则导致后续分页的空列表断言失败。已将新增用例改为 finally 清理，并用 120 秒租约完成查询；保留原占用值和分页断言。首轮实际覆盖的故障转发及策略拒绝只作为该轮证据，不能称为最终完整套件通过。 |
| 后续完整重跑 | 未通过。主机负载曾超过 200；出现短租约在查询前过期、500 ms Redis 预算返回 503、转发启动等待超时。保留原有短 TTL 与业务超时断言，仅增加测试工具启动/清理等待，不用这轮结果证明正常策略回归通过。 |
| 管理 API 定向 Istio | 未通过环境启动，未进入九项功能用例。Redis 就绪探针失败，网关 ConfigMap 挂载缓存同步超时、15021 就绪端口拒绝连接，随后网关 rollout 超时。清理等待也曾超时，后续继续清理本轮命名空间。 |
| Doris/Kafka 配额定向 | 本轮未执行，两种模式均不能标为通过。`--quota-management-only` 保留为可重复执行入口，未用历史用户头定向结果替代本轮验收。 |

主要证据：

- 单元、构建和 ABI：`/tmp/quota-serial-test.log`、`/tmp/quota-build-final.log`、`/tmp/quota-e2e-build.log`；最终检查另存 `/tmp/quota-final-unit.log`。
- 独立真实 Redis：`/tmp/quota-realredis.log`，用例源码为 [quota_realredis_test.go](../../internal/counterservice/handler/quota_realredis_test.go)。
- 首轮并发：`/tmp/quota-conn-e2e/report.md`、`results.json`，73/1 状态保留。
- 后续环境及短 TTL 失败：`/tmp/quota-conn-e2e-final/`、`/tmp/quota-conn-e2e-verified/`，不覆盖早先结果。
- 管理定向环境失败：`/tmp/quota-conn-management/report.md`、`results.json`、`failure-pods.txt`、`failure-events.txt`。

新版本 API 与 Lua 组件行为已验证；完整 Kubernetes 故障矩阵、双插件热更新及生产 G0–G5 验收仍未完成。

最终检查：`/tmp/quota-final-unit.log` 的完整 `make test` 退出码为 0。已确认本轮并发测试及 peer 命名空间不存在；Doris/Kafka 定向命名空间未创建。独立 Redis 测试容器已移除，诊断文件继续保留。未执行生产部署。
