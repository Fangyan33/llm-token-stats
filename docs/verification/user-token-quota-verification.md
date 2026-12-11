# 用户 Token 配额验证

环境为本地 `kind-kind` 和 Istio `proxyv2:1.13.5`。政策、数据流及配置详见[功能规格](../spec/user-token-quota.md)和[实施计划](../spec/plan/user-token-quota.md)。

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
