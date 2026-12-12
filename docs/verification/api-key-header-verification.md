# API key 请求头配置验证

2026-12-11 验证了采集和限流两个 Wasm 插件读取 API Key 的顺序。两者都按 `api_key_header` 数组顺序查找请求头。

- 对 Authorization，沿用 Bearer 解析逻辑并去掉前缀。
- 对其他请求头，直接使用头值。
- 如果配置缺失、为 null 或为空数组，按客户端未提供 API Key 处理。

配置规则见[采集配置](../spec/gateway-collection.md#91-插件配置)，运行与清理步骤见[测试手册](../collection-testing.md#api-key-请求头来源专项)。

## 单元测试与构建

- `make test` 完整通过：契约检查、139 项 Python 测试、主 Go 模块及两个独立 Wasm 模块的竞态测试。
- `make wasm` 通过：两个 Wasm 构建及 ABI 检查、采集 SDK 宿主缓冲所有权检查通过。
- 覆盖配置类型、大小写规范化、重复/空/非法头名、最多 8 个候选、缺省/null/空数组、候选回退、Bearer 解析、无空白 ASCII/逗号/4096 字节边界、临时凭据缓冲清理，并核对限流 acquire 密钥与 Token 配额摘要。
- 本地日志：`/tmp/api-key-make-test.log`、`/tmp/api-key-wasm.log`。

## Kubernetes 定向验证

使用本地 `kind-kind` 和固定 `istio/proxyv2:1.13.5`。采集只运行 `integration` 组中以下三个顶层用例，全部出现 `--- PASS`，无失败或跳过；未执行完整 E2E、deployment、ecds 或 coexistence 组。

| 用例 | 结果 | 验证边界 |
| --- | --- | --- |
| TestAPIKeyHeadersThroughGateway | PASS | 5 类配置 × 8 类输入，共 40 个场景；真实 Envoy 转发请求，合成 gRPC 接收端核对实际 Start 密钥及存在的配额摘要。此项不证明持久化成功。 |
| TestBearerPrivacyAndInvalidInputs | PASS | 真实采集链路，合法/重复/拼接/缺失/非 Bearer 凭据；检查业务转发、Doris、Kafka 及组件日志的隐私。 |
| TestWasmConfigurationDiagnosticsAndFailOpen | PASS | JSON 和 Struct 各注入多字段错误、类型错误和 API key 头名重复；核对诊断、业务正文透传与敏感内容不入日志。 |

成功运行诊断目录：`.tmp/k8s-collection/kind-kind/metering-wasm-api-key-headers/314ecc989bbd/`，含 `result.json` 与 `integration.log`；入口日志 `/tmp/api-key-k8s-rerun.log`。

采集 Wasm SHA-256 为 `83cb82955615c782e86111ee96a2be60595edd787c76c1f063b28374858d2624`。

首轮新增用例的合成接收端漏填 ACK 原因码，触发 Wasm 协议保护而漏采，业务仍为 200。修正接收端后，重跑相同三个顶层用例及其全部子用例通过，未放宽断言。首轮诊断保留于同目录下的 `e29a79bf5d09/`。

限流使用 `make k8s-test-rate-limiter` 的 `--headers-only` 专项，真实 Istio 双副本网关、Counter Service、Redis 与可控业务 fixture：

| 用例 | 结果 | 验证边界 |
| --- | --- | --- |
| GW-APIKey有序候选 | PASS | 自定义头优先；Bearer 去前缀；缺失、重复、空白、逗号、超长回退；全部无效时空 Key。 |
| GW-APIKey空配置 | PASS | 字段缺失、null、空数组均向 acquire 传空 Key，业务 200。 |
| GW-APIKeyAuthorization | PASS | 仅配置 Authorization 时忽略其他头；方案名大小写和多空格解析；重复头无效。 |
| GW-APIKey策略与故障放行 | PASS | 自定义 Key 槽满返回 429，其他 Key 为 200；acquire 返回 503 时业务 200；重复头名配置禁用功能且无 acquire 调用。 |
| ENV-原有资源配置保持 | PASS | 原有 Deployment、EnvoyFilter、ConfigMap 配置与副本数保持。 |

限流诊断目录：`dist/e2e/api-key-headers/`，含 `report.md`、`results.json`、清单、网关配置转储及日志；入口日志 `/tmp/api-key-rate-e2e.log`。专项 5 PASS、0 FAIL。

两轮采集测试后均显式删除 `metering-wasm-api-key-headers`；限流脚本完成自动清理后，再执行显式删除检查，确认 `llm-token-stats-api-key-e2e` 和其 `-peer` 命名空间均已删除。本地诊断保留。

以上属于本地单元验证和隔离 Kubernetes 定向 E2E，不代表生产 G0–G5、容量或长期稳定性验收；没有覆盖 Envoy/VM 宿主崩溃等未改动边界。
