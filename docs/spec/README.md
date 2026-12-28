# AI 网关功能规格

查配置、数据格式或接口行为时，请先按功能查阅对应规格。涉及管理 API 的章节同时说明请求、响应、错误处理和兼容性。下方按实现进度列出各项功能。

## 已实现

- [网关采集](gateway-collection.md)、[请求头、请求正文与输入估算](request-collection.md)、[TTFT 与 TPOT](request-performance.md)
- [服务与客户归属查询](identity-lookup.md)、[小时、日、月用量汇总与小时请求统计](daily-monthly-summary-design.md)
- [Service 端口并发限流](service-concurrency-pools.md)
- [Token 用量限流与配额](user-token-quota.md)
- [独立 Envoy 推理服务池](standalone-inference-pool.md)，支持文件型 EDS、池级 EPP 和 Helm 优先级排队

## 部分实现

- [API Key 认证与服务授权](api-key-auth.md)已提供认证 Wasm、测试模拟器、外部服务接入和 Istio 过滤器渲染。基于 Redis 的授权管理和管理 API 仍在设计中。

## 拟实现或待评审

- [计量平台、计费、账单和对账](token-metering-platform.md)
- [可选的用量明细归档](archive-optional-design.md)

开发步骤见[实现计划](plan/README.md)，历史实测见[验证记录](../verification/README.md)。
