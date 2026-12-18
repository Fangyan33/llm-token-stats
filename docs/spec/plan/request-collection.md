# 请求头、正文与输入估算实现

功能已实现。对外行为和数据格式见[功能规格](../request-collection.md)。

## 从 Wasm 回调到开始事件

请求头校验和快照在 [Wasm 主模块](../../../plugins/gateway-observer/main.go)，请求正文分片在 [request_body.go](../../../plugins/gateway-observer/request_body.go)。Observer 在 [request_body.go](../../../internal/observation/request_body.go) 按偏移接收片段并登记资源，完整 EOS 后交给[分词池](../../../internal/requesttokens/pool.go)。

```text
请求头 → 按优先级冻结头快照，开始有界归属查询
请求正文 → 验证偏移和预算，完整后交池处理；失败时将估算标为未知
池任务 → 校验完整 JSON，提取 model 和选中字段，独立计算文本及工具 token
开始事件 → 归属和请求处理结果都就绪时只取出一次
响应侧 → 按正常路径解析、ACK 和定稿，可先产生 usage_observed
```

Observer 使用独立的分词池。等待队列的条数或字节数只要有一项达到上限，就跳过本次计数。任务出队后继续占用正文和执行额度，直到任务返回才释放执行槽位。关闭时不会启动替补 goroutine。

请求处理最多可使用 parser_budget_bytes 的一半。拼接正文、解析 JSON 和执行 BPE 前，还需要预留 `32 × body_bytes + 65536` 的临时额度。验收网关内存时仍需对照测量启用前后的 RSS。

选择器在配置加载时用 [Compile](../../../internal/requestbody/select.go) 校验并编译。任务中用完整 JSON 的扫描结果获取字段，先限制 model 转义长度再解码。最终 [Fit](../../../internal/requestbody/fit.go) 按配置顺序计入整个事件的 JSON 编码开销。分词算法位于 [count.go](../../../internal/requesttokens/count.go)，只由 Observer 使用；原生依赖为 `github.com/tiktoken-go/tokenizer v0.7.0`。不可用的模型字段不应覆盖有效输入估算，不可用的计数也不应抹除已验证的模型字段。

## 读写升级

输入估算沿用现有 token 类型化列。先升级 Consumer 接受请求输入 estimated，再升级 Observer，最后更新 Wasm 并显式开启开关。schema_version 保持 1；旧 Consumer 会拒绝带估算的请求事件，不能先开启采集。

关闭开关可恢复原有请求事件形态，响应契约和汇总口径保持一致。

已有库先执行 007 添加 Map 列，确认列变更完成，再执行 008 更新明细视图。Kafka 模式随后升级 Consumer，两种模式均在升级 Observer 后配置选择器。

禁用选择器可将 `request_body_selectors` 恢复为空列表，已入库字段仍可查询。日、月汇总使用原有的列和统计口径。

## 验证

验证使用 `make test`、`make wasm`、`make k8s-test K8S_TEST_ARGS='--context kind-kind'`。正式集成用例覆盖开启/关闭、1M 输入、合法空文本、无效正文、缺少正文、非法/缺失模型及响应缺 usage，逐请求核对 Kafka 到 Doris，检查请求估算未替代响应数值或进入有效用量。

输入 token 的正式接入证据见[正式事件接入验证](../../verification/request-body-token-event-verification.md)；后续 request_model 验证见[请求模型验证](../../verification/request-model-verification.md)。

原型专用 CLI、基准程序和压测脚本已移除。[原型阶段 RSS 报告](../../verification/request-body-token-prototype-verification.md)保留当时的 2 QPS 实测。正式链路的容量门槛见[网关采集规格](../gateway-collection.md#11-容量与验收)，200 QPS、60 秒流及额外 RSS 上限仍待完整验收。
