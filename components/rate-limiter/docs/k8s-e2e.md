# 本地 Kubernetes 并发限流 E2E

在主仓库根目录执行 `make k8s-test-rate-limiter`。需要本地 `kind-kind`、Istio 控制面、Docker、TinyGo 0.40.1 和 `nghttp`。目标会构建测试镜像、导入隔离集群并运行全部[限流用例](k8s-e2e-cases.md)。通过 `RATE_LIMITER_E2E_ARGS='--loading-only'` 仅运行加载故障用例，或传入 `--namespace` 和 `--output` 指定隔离命名空间与报告目录。

测试由两个网关副本、Counter Service、Redis 和可控 HTTP/SSE 上游组成。真实 Wasm 及控制面的加载故障由 Kubernetes 流量验证。结果写入 `results.json` 和 `report.md`，并保留网关配置及日志。套件结束时删除本次创建的命名空间。双插件共存使用主仓库 `make k8s-test` 的 `coexistence` 专项。
