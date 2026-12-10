# 并发限流历史资料

- [早期需求](specs/PRD.md)与[已替代的限流契约](specs/rate-limiting-contract.md)
- `plans/` 保存 Counter Service、Redis 配置和早期 E2E 工作包。
- `superpowers/` 保存分布式 Wasm 和 ZSET 租约迁移的分阶段记录。

当前行为见[Service 端口并发限流规格](../spec/service-concurrency-pools.md)，执行测试见[Kubernetes 测试说明](../k8s-e2e.md)。
