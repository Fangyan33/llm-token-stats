# 实现计划

从代码入口追踪一次请求时，可在这里查找各模块的职责、执行顺序、状态变化和异常恢复流程。涉及分支或多次写入的步骤附有伪代码。配置和 API 定义见[功能规格](../README.md)。

## 已实现

- [网关采集](gateway-collection.md)
- [请求头、正文和输入估算](request-collection.md)
- [服务与客户归属查询](identity-lookup.md)
- [TTFT 与 TPOT](request-performance.md)
- [小时、日、月用量汇总与小时请求统计](daily-monthly-summary-design.md)
- [Token 用量限流与配额](user-token-quota.md)
- [独立 Envoy 推理服务池](standalone-inference-pool.md)，支持文件型 EDS、池级 EPP 和 Helm 优先级排队

## 部分实现

- [API Key 认证与服务授权](api-key-auth.md)已提供认证 Wasm、测试模拟器、外部服务接入和 Istio 过滤器渲染。基于 Redis 的授权管理和管理 API 仍在设计中。

## 拟实现或待评审

- [计量、计费、账单与对账平台](token-metering-platform.md)
- [可选的用量明细归档](archive-optional-design.md)

被替代的工作包见[历史实现计划](../../archive/README.md)，实测证据见[验证记录](../../verification/README.md)。
