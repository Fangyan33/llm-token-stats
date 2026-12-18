# 实现计划

从代码入口追踪一次请求时，可在这里查找各模块的职责、执行顺序、状态变化和异常恢复流程。涉及分支或多次写入的步骤附有伪代码。配置和 API 定义见[功能规格](../README.md)。

## 已实现

- [网关采集](gateway-collection.md)
- [请求头、正文和输入估算](request-collection.md)
- [服务与客户归属查询](identity-lookup.md)
- [TTFT 与 TPOT](request-performance.md)
- [日/月用量汇总](daily-monthly-summary-design.md)
- [按用户的 token 配额](user-token-quota.md)

## 拟实现或待评审

- [独立 Envoy 推理服务池](standalone-inference-pool.md)
- [按用户的 token 配额](user-token-quota.md)
- [独立 API Key Auth](api-key-auth.md)
- [计量、计费、账单与对账平台](token-metering-platform.md)
- [可选的用量明细归档](archive-optional-design.md)

被替代的工作包见[历史实现计划](../../archive/README.md)，实测证据见[验证记录](../../verification/README.md)。
