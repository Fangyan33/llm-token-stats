# 网关本地拒绝状态码验证

2026-12-25。使用 Go 1.25.8、TinyGo 0.40.1。测试使用合成数据。既有 Doris DDL、事件 Schema、Consumer 和汇总逻辑保持不变。

## 验证口径

每次策略拒绝上报一次，Observer 按相同的 `observation_id` 生成一条 `request_started` 和一条 `usage_observed`。请求行的 `http_status` 为 NULL，`usage_status=not_applicable`。两行的输入和输出 Token 均为 NULL。响应行通过 `http_status` 记录状态码，`usage_status=unknown`、`usage_eligible=false`。查询结果不能单凭状态码判断由哪个组件返回。

## 本地测试

- `make test` 验证两种数据来源的批次转换、原有事件 Schema、配置错误和资源不足。入库断言读取实际序列化的 Stream Load 行，核对空值及类型。
- `make -j3 wasm` 校验三个插件的 ABI 和宿主缓冲区所有权。
- `python3 scripts/standalone_auth_test.py` 的 9 个真实 Envoy 用例通过。独立 Envoy 和 Istio 代理容器均验证认证 401/403、配额 400/429、并发 429，检查请求未到达上游、重试响应头保留、上报消息不含策略原因、请求路径、HTTP 方法、凭据和正文，并连续发送 35 个认证拒绝请求验证回调释放。
- 独立 Envoy Helm 渲染测试 20 项全部通过。

## 隔离网关验证

在 Kind 的 Kubernetes 1.22.17、Istio 1.13.5 上执行 `coexistence --quota-management-only`，Observer 直写临时 Doris。11 个场景、20 个网关请求全部通过，覆盖流式用量注入、配额准入和隔离、用户重置、禁用、删除重建、策略拒绝，以及 Counter Service 和 Redis 各自的故障放行与恢复。

补充验证 Auth 401/403 和并发 429。停止 Observer 后，认证拒绝仍返回 401/403。再停止认证服务，普通请求返回 200，触发并发限制仍返回 429，恢复额度后返回 200。

隔离库共查到 18 次拒绝（含探测请求），其中 400 有 3 次、401 和 403 各 1 次、429 有 13 次。按观察 ID 和请求开始时间关联，`events_raw` 中 18 条请求和 18 条响应一一配对，共 36 条事件。`request_statistics` 同样为 18 条，`usage_effective` 为 0 条。核对 `events_raw` 表结构与 `event_json`，均未新增拒绝阶段、原因、请求路径或 HTTP 方法字段。

本次为定向测试，未运行 Kafka 实链路或生产 G0–G5 验收。
