# 实现计划

这里记录代码入口、模块职责、处理顺序、状态转换和恢复逻辑。需要说明分支或写入顺序时使用伪代码。功能行为、设计及 API 契约见[功能规格](../README.md)。

## 已实现

- [网关采集](gateway-collection.md)
- [请求头、正文和输入估算](request-collection.md)
- [服务与客户归属查询](identity-lookup.md)
- [TTFT 与 TPOT](request-performance.md)
- [日/月用量汇总](daily-monthly-summary-design.md)

## 拟实现或待评审

- [独立 Envoy 推理服务池](standalone-inference-pool.md)
- [按用户的 token 配额](user-token-quota.md)
- [独立 API Key Auth](api-key-auth.md)
- [计量、计费、账单与对账平台](token-metering-platform.md)
- [可选的用量明细归档](archive-optional-design.md)

被替代的工作包见[历史实现计划](../../archive/README.md)，实测证据见[验证记录](../../verification/README.md)。
