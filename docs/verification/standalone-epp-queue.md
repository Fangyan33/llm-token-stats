# 独立 Envoy 与 EPP 出队顺序验证

2026-12-17，隔离环境 `kind-kind`，Kubernetes 1.22.17。使用当前工作区构建的独立 Envoy 1.40.2 镜像 `llm-token-stats-envoy:queue-1e11e001d350` 和真实 llm-d-router EPP v1.1.0（启动日志提交号 `16d145f3078621f2ed4a7b795259be4692c58505`）。

**结论**　9 轮共 57 个正式请求均按等级优先、同级不同 Key 轮询、同 Key 先进先出完成 EPP 调度。额外假设“先入队的 Key 一定先轮到”在 3 轮中不成立。仅 2 轮模型接收顺序与出队顺序完全相同，按模型接收顺序验收严格排序未通过。

## 方法

使用 Helm 渲染一个池和一个 EPP，开启认证及优先级队列，使用默认 least_request，测试等待上限设为 45 秒。保留真实认证、限流、采集 Wasm，省略 Counter Service 和 Observer 容器，后两条链路故障放行。认证和模型由 Python fixture 提供，所有业务请求使用同一模型名。未运行 Istio 或真实推理负载。

1. 让模型上报等待数 20 和 KV 使用率 0.95。确认 EPP 的 effective saturation 为 4。客户端统一伪造 high 等级和相同身份，真实 Wasm 根据 mock 授权结果写入等级和 Key 摘要。
2. 每次提交一个异步请求，等待 EPP 的 `flow_control_queue_size` 按摘要和优先级达到预期，再提交下一个。全部进入队列后确认模型尚未收到请求。
3. 将等待数降到 0、KV 使用率降到 0.1。按 `requestID` 关联 EPP 的 `Item enqueued.`、`Request removed from queue`、`Item dispatched.` 及 `Flow control outcome`。核对每个请求的结果为 Dispatched、HTTP 200、模型恰好收到一次。模型记录的是读取完整请求后的顺序。

## 结果

A、B 为两个 high Key（100），M 为 middle（0），L 为 low（−10）。数字代表同一 Key 的提交顺序。三组环境的 EPP 出队顺序相同。

| 轮次 | 入队 | EPP 出队 | 双网关独立认证 Service 的模型接收顺序 |
|---|---|---|---|
| 1 | L1 M1 A1 A2 B1 | A1 B1 A2 M1 L1 | A1 B1 A2 M1 L1 |
| 2 | L1 M1 M2 A1 A2 A3 B1 B2 | A1 B1 A2 B2 A3 M1 M2 L1 | A1 B1 B2 A2 A3 L1 M2 M1 |
| 3 | M1 L1 B1 B2 A1 A2 | A1 B1 A2 B2 M1 L1 | A2 B1 A1 M1 B2 L1 |

第三轮原断言要求 B1 先出队，三个环境都因该断言报错。保留原结果并独立核对每个 Key 的队内顺序和跨 Key 的轮询。EPP 向 Envoy 返回调度结果后，多个请求可并发转发，单网关也观测到接收顺序变化。本次未定位具体在哪一段发生重排。

## 本地证据

`dist/e2e/queue-order-summary.txt` 汇总全部正式轮次。下列目录包含 `result.json`、原始日志、饱和和释放后的指标快照。双网关场景 A、M 经网关 0，B、L 经网关 1。

- `dist/e2e/queue-b8826e73/` 单网关。
- `dist/e2e/queue-9a43e76f/` 双网关，认证 mock 使用模型发现服务地址。
- `dist/e2e/queue-ae3c31bf/` 双网关，认证 mock 使用独立 Service 的 ClusterIP。

另有一次探索试验 `queue-db7def6b`，以及 `queue-d89a5914`、`queue-032936bc` 两次未完成的复测，均未计入 57 个请求。两次复测均出现 anonymous 队列，等待预期 Key 摘要超时。后一次网关记录了认证调用派发失败，未确定根因。独立认证 Service 复测的正式请求均命中预期身份。

在原工作区复核日志可执行以下命令。

```sh
python3 dist/e2e/verify-queue-order.py queue-b8826e73 queue-9a43e76f queue-ae3c31bf
```
