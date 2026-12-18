# 限流合仓验证

**合仓后的双插件测试未全部通过。** 2026-12-10 在 `kind-kind` 上执行测试，集群使用 Kubernetes 1.22.17、Istio 1.13.5 和代理镜像 `istio/proxyv2:1.13.5`。下文分别记录构建、单项测试和故障场景的结果。

- `make test` 通过，覆盖 137 项 Python 用例及根模块、采集 Wasm、限流 Wasm 的 Go race 测试。两个 Wasm 通过 ABI 检查。
- `make k8s-test-rate-limiter` 的 69 项全部通过。两个网关副本验证了新 Host 名单、API Key 并发配额、超限拒绝、故障放行和恢复。报告位于 `dist/e2e/20261210-071429/report.md`。
- `make package PACKAGE_DIR=/tmp/limiter-refactor-package` 生成统一发行包，`SHA256SUMS` 全部通过。归档包含 Counter Service 镜像，其内置限流 Wasm 的 SHA-256 与发行包 `wasm/rate-limiter-plugin.wasm` 相同。
- 双插件 `coexistence` 实测确认名单独立生效。同一业务请求在限流名单未命中时抵达真实上游并返回 200，采集的用量记录在 Doris 可见。Counter Service 和 Redis 分别停机时两个网关副本均转发，依赖恢复后重新按策略返回 429。
- 双插件共存复测在 Observer 停机阶段捕获两个 Envoy 的段错误，影响 HTTP 请求。原始日志位于 `.tmp/k8s-collection/kind-kind/metering-wasm-refactor-retry/4f3e4ce78a97/gateway-before-restart.log`。
- 重构前提交 `8f9d393` 在同一集群复现两个 Envoy 段错误。对照组在 Observer 停机后通过 429 和 200 断言，随后两个代理各重启一次，Observer 恢复用例等待 Doris 可见超时。对照日志位于 `/tmp/limiter-head-control/.tmp/k8s-collection/kind-kind/metering-wasm-refactor-baseline/556f1af935ba/gateway-before-restart.log`。
- 把名单独立验证移到套件末尾后，原有场景中的九项通过，Observer 停机用例仍在等待 429 时超时，末尾用例未执行。本轮诊断位于 `.tmp/k8s-collection/kind-kind/metering-wasm-refactor-final/a0e605d1b89a/`。双插件专项未通过。
- 本次创建的限流、双插件和对照组测试命名空间均已清理，诊断保留在本地。
