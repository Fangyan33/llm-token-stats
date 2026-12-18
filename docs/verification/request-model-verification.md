# 请求模型保存与 Wasm 不变验证

2026-11-13 验证了在不修改 Wasm 的情况下保存请求模型。已有请求正文采集功能的网关可复用原有 Wasm 制品。

Observer 在校验完整 JSON 并扫描顶层字段时一并读取 `model`，保存到 `request_started.request_model`。整个过程无需第二次扫描正文，也不会增加网关读取、复制或旁路传输的开销。

模型名必须是合法的 UTF-8 字符串，长度不超过 1024 字节，不能全为空白或包含控制字符。解码前还会检查 JSON 转义后的最大长度，避免为超长字段分配大块内存。

完整 JSON 中的模型标识可独立保存：即使 messages 无法计数，request_model 仍可已知，输入 token 保持 null/unknown。关闭请求体采集、正文不完整、非法 JSON、超限、队列或执行额度不足时不猜测模型；缺失或非法 model 仅将该字段置 null，不改变输入计数、响应资格或服务端 usage。

request_model 仅写请求事件；响应事件此字段保持 null，response_model 仍来自上游。模型标识不会切换固定 o200k_base 分词器，也不用于推断实际执行的后端模型。

继续使用已有 Doris request_model 列，不增加列、事件字段或内部传输字段。Consumer 契约放开了开始事件 request_model 必须为 null 的限制，仍保留类型和 1024 字节边界；更新时先 Consumer、再 Observer。

复用原有 Wasm 时，需确认 request_body_capture_enabled 已开启。

## 验证

- make test 通过：118 项 Python 测试、8 个事件样例及规范编码/摘要一致性、主模块与独立插件 Go 竞态测试。
- 原生边界覆盖：模型缺失、非字符串、空白、控制字符、1024 字节及超限、UTF-8 和 JSON 转义边界、重复键/非法 JSON；模型合法而 messages 不可计数仍保存模型。Observer 异步汇合、一次发送、正文失败、资源不足和响应缺 usage 回归通过。
- make build k8s-test-build、相关 Go 包 vet 通过。复用已有 Wasm 制品进行真实 Kubernetes 验证，没有重建或替换 Wasm。
- kind-kind 完整部署/故障回归通过，Go 集成 28/28 PASS、0 FAIL、0 SKIP。请求采集开启/关闭各 8 项，共 16 项真实 Envoy → Observer → Kafka → Consumer → Doris 场景通过，涵盖 1M 输入以及非法/缺失 model。
- 集成用例逐请求检查原正文 SHA256、类型化 request_model 与 event_json 一致，以及响应事件没有混入请求模型。直接读取 Doris 得到五条 request_started/requested-model，其中输入分别为 NULL、0、1、3、1000000；NULL 对应合法模型但 messages 不支持计数。输入来源和响应数值保持原规则。

本轮开始前记录了 Wasm、SDK、配置/协议相关源码及制品的 109 项 SHA256，完成后逐项相等。Wasm 制品仍为 `4dcced4cbf2abcd150eb57ce814ef5e3f281ac622d4665691451961cbd339e37`。

未修改插件代码、SDK、Wasm 配置字段或 gRPC 传输协议。

仅清理本轮拥有的隔离测试资源，诊断文件保留。本轮没有生产部署或新的 RSS 容量测量。

## 本地证据

- 完整集成日志（`.tmp/k8s-collection/kind-kind/metering-wasm-verify/1dfb7d2b8a72/integration.log`）、部署与故障验收（`.tmp/request-token-prototype/request-model-k8s.log`）、清理记录（`.tmp/request-token-prototype/request-model-clean.log`）。
- 最终 make test（`.tmp/request-token-prototype/request-model-test-final.log`）、构建（`.tmp/request-token-prototype/request-model-build.log`）、实际 Doris 模型列（`.tmp/request-token-prototype/request-model-doris.tsv`）。
- Wasm 和传输文件变更前摘要（`.tmp/request-token-prototype/request-model-wasm-before.json`）。

这些日志位于本地忽略目录 `.tmp/`。当前配置与 SQL 查询见[请求输入与模型采集](../spec/request-collection.md)。
