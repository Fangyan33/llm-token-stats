# 验证记录

这里按场景收录已经执行过的检查。阅读时请先核对测试日期、版本和环境。单项测试通过只说明该场景符合预期，完整回归和生产验收需分别查看报告结论。

报告中的 `.tmp/` 路径指向执行测试的机器，仓库不包含这些本地日志。

## 网关、事件与发布

- [独立 Envoy 上游热更新与健康探针](standalone-eds.md)

- [独立 Envoy 与真实 EPP 出队顺序](standalone-epp-queue.md)

- [采集链路历次验证](gateway-collection-verification.md)、[大上下文响应采集](gateway-response-collection-verification.md)、[观察时长](observation-duration-verification.md)
- [ECDS 故障与恢复](envoyfilter-ecds-verification.md)、[请求标识](request-id-verification.md)、[请求头](request-header-verification.md)、[请求模型](request-model-verification.md)
- [请求输入估算正式事件](request-body-token-event-verification.md)、[请求输入估算原型](request-body-token-prototype-verification.md)、[TTFT 和 TPOT](request-performance-verification.md)
- [API Key 请求头配置](api-key-header-verification.md)、[Observer 断流后的网关故障与修复](observer-stream-disconnect.md)
- [限流合仓验证](rate-limiter-reorganization-verification.md)、[用户 Token 配额](user-token-quota-verification.md)

## 数据库与汇总

- [Consumer 大批次](consumer-batch-limits-verification.md)、[数据库迁移精简](database-schema-cleanup-verification.md)、[北京时间日历](beijing-calendar-verification.md)、[T+1 日/月汇总](async-usage-summary-verification.md)

## 容量与性能

- [单网关 200 QPS](gateway-capacity-200qps-verification.md)、[1M 混合上下文与 1000 QPS](gateway-capacity-1m-1000qps-verification.md)
- [QPS 和 RSS 诊断](gateway-performance-diagnosis-and-optimization.md)、[优化后的复测](gateway-performance-optimization-verification.md)

复现入口见[AI 网关测试用例指南](../testing-guide.md)。
