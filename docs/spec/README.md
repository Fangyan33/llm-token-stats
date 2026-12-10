# 功能规格

这里记录功能范围、用户可见行为、组件设计、配置及数据协议。管理 API 契约在对应规格中定义，包括请求、响应、错误及兼容性。

## 已实现

- [网关采集](gateway-collection.md)、[请求头、请求正文与输入估算](request-collection.md)、[TTFT 与 TPOT](request-performance.md)
- [服务与客户归属查询](identity-lookup.md)、[日/月用量汇总](daily-monthly-summary-design.md)
- [Service 端口并发限流](../../components/rate-limiter/docs/spec/service-concurrency-pools.md)

## 拟实现或待评审

- [按用户、API Key 和业务 Service 限制 token 用量](user-token-quota.md)
- [独立 API Key Auth 服务](api-key-auth.md)
- [计量平台、计费、账单和对账](token-metering-platform.md)
- [可选的用量明细归档](archive-optional-design.md)

开发步骤见[实现计划](plan/README.md)，历史实测见[验证记录](../verification/README.md)。
