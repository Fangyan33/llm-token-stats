# 网关采集实现

功能已实现。对外行为和数据格式见[功能规格](../gateway-collection.md)。

## 采集请求与共享流

排查一条观察记录时，可以按数据流查找代码。

1. [Wasm 主模块](../../../plugins/gateway-observer/main.go) 注册插件入口、Root 和流回调。
2. [budget.go](../../../plugins/gateway-observer/budget.go) 管理整个 Pod 的资源额度。[request_body.go](../../../plugins/gateway-observer/request_body.go) 负责请求正文分片。
3. Observer 在 [server.go](../../../internal/observation/server.go) 中接收数据、管理观察状态并生成最终事件。

```text
请求头进入 → 检查入口条件和额度 → 冻结元数据并登记 Start → Continue
请求或响应正文回调 → 预领额度 → 按片旁路发送 → Continue
业务流结束 → 入队 End → 等待关闭 ACK 或观察超时清理
累计 ACK → 释放该传输已确认的批次；单观察 ACK → 更新该观察
传输故障 → 标记通道失效并有界清理；后续新请求可以使用重建的通道
```

### SDK 最小扩展

固定 SDK 副本只增加 gRPC stream/send/cancel、Root token 回调和不 panic 的指标操作。更改记入 [PATCHES.md](../../../third_party/proxy-wasm-go-sdk/PATCHES.md)。

不将 gRPC-Go、tokenizer 或 JSON/SSE 解析器编入 Wasm。

### 上下文和状态机

HTTP context 保存必要标志及轻量观察指针，Root 保存观察表、超时堆、固定传输及批次账本。Start 元数据最多 6144 字节。请求正文默认只统计字节数及 EOS；显式开启时先申请总额度和四分之一请求体子额度，按单片最多 16 KiB 读取并旁路发送，不解析或校验 JSON。所有回调 Continue。

响应每次最多读取 16 KiB，逐片进入共享批次，不为每请求保留响应尾部窗口。

Wasm 直接向每条共享传输的固定上限批缓冲编码，先领取 Pod 额度再读取最多 16 KiB 响应；发送和接收缓冲使用后清零。普通确认单遍校验并复用 ACK 数组；累计确认清空记录中的引用并复用队列。

通道故障先标记失效，回调最多回收 64 项，tick 合计另回收最多 256 项；通道观察通过双向链表定位，取消控制帧进入共享批次。取消未确认前继续持有 native 额度。

卸载没有后续 tick，需要排空残余状态，不将这部分生命周期成本等同于正常回调上限。

metrics_enabled 默认为 false：不定义或更新 Wasm 自定义 metering_* 指标；与采集数据、额度控制独立。true 时 Counter 在事件发生时更新，三个资源 Gauge 每秒汇总，加载和清理时同步最终值。

Observer/Consumer 指标及原始回调时间不受此开关影响。

HTTP context 完成后发送 End，Root 在收到关闭 ACK 或超时后释放观察。共享流关闭后清理其观察和账本。指标失败不得 panic。主线程初始化共享账本，Worker 克隆后使用同一账本分块领取额度；vm_id 必须稳定且 Pod 只能安装一个本采集插件实例。

### Pod 额度和 native 资源回收

Pod 级 SharedData CAS 账本同时限制观察数、待发及未确认载荷、记录数。Worker 分块额度为 1 MiB、1024 条记录、256 个观察；无额度立即放弃，不排队等待。额度包括尚未 flush 的批次，累计 ACK 后释放。

Worker 不活动时归还空闲块，正常卸载归还剩余额度；不靠租约到期回收可能仍持有 native 缓冲的额度。额度配置不一致时新实例停用采集，调整额度须重启 Pod；异常 VM 无法清理时可能保守保留额度，恢复前允许漏采。

取消 hostcall 失败时保留未确认 native 缓冲的额度并重试；卸载时仍失败则保守保留共享额度直至 Pod 重启。VM/Envoy 故障和代码替换期 native 状态的实际释放仍须在目标镜像测量；业务优先。

## Observer 接收与一次定稿

### 状态管理

每条共享流只有接收、ACK 写入和串行处理协程及有界队列，不按观察创建永久协程、ticker 或 gRPC 流。归属查询只在开始时产生独立有界任务。观察表及超时堆独立定稿，单次 ACK 最多 32 KiB/128 项，阻塞写超过 2 秒结束传输。

Observer 不再接受 max_observation_ms 配置项。内部从接纳 Start 后固定 1 小时＋5 秒清理没有收到 End/Cancel 的观察，避免共享传输仍正常时残留观察永久占用额度；正常 End/Cancel 或传输故障仍会提前清理。

更新部署时移除旧配置字段，先更新并确认 Observer 就绪，再更新 Wasm 配置及制品。该兜底不表示所有观察至少保留 1 小时。

取消累计 100 ms 墙钟解析期限和输入 16 倍累计预留。每观察按必要状态及实际保留响应缓冲计账；分配前做有界临时预留，解析后按保留容量归还，较大的已完成 SSE 行/事件立即释放。

parser_budget_bytes 默认 10 GiB、最大 64 GiB，按内存实际需要配置 Observer 资源；超过额度只取消采集。max_active_observations 默认/最大 1048576，max_connections 默认 1024、最大 4096。

## 事件编码、投递与冲突恢复

字段值由 Go 固定 struct 编码，字段顺序固定、无缩进，按 Schema 对可空字段输出 null，可省略的请求正文 Map 只在存在有效选中项时输出，字符串采用 Go encoding/json 默认转义；不接受同名重复 JSON key、未知顶层字段或自由扩展 map。

Consumer 解码后按同一 schema struct 重编码为 `event_json`，计算 SHA-256 小写十六进制 `payload_hash`。摘要不含 Kafka 坐标/入库时间，包含 producer_id、事件时间和全部业务字段。重放保留原事件，不重新生成时间或 producer_id。

Consumer 在提交 offset 前按本批 UUID 跨全部在线分区核对事件变体、开始时间和身份摘要，发现冲突即写 `request_conflict_ids` 并确认可见。

每分钟补偿检测从持久消费水位及在线分区巡检恢复输入，不依赖内存中的最近 UUID；详见[组件运行说明](../../collection-components.md#consumer-恢复与统计边界)。当前变体共存时视图立即隔离；标记保证其中一份过期后仍隔离。

检测器若无法在最早证据过期前持久化标记，暂停对外有效用量查询并报警。日志仅输出事件 ID/摘要，不输出 `event_json`。

落库入口在[批次处理器](../../../internal/consumer/processor.go)。直写走[本地持久队列与写入端](../../../internal/producer/direct.go)，Kafka 模式由[分区批处理](../../../internal/ingestworker/batching.go)维护连续提交。批次只有在原始或拒收行、冲突证据、日期通知及回执都可见后才能回收或提交 offset。

## EnvoyFilter 加载

[EnvoyFilter 模板](../../../deploy/gateway/envoyfilter.yaml) 为 ECDS 远程 Wasm 配置制品地址、摘要及 `nack_on_code_cache_miss`。HTTP filter 订阅同名扩展，使用 `apply_default_config_without_warming` 先装入透明兜底。由[渲染脚本](../../../scripts/render_gateway_filter.py)按部署配置生成清单，再核验过滤器在目标网关实际激活。故障验证检查真实请求是否转发，并确认采集状态是否按预期退回或恢复。

## 构建、部署与验证

当前基线为 Go 1.25.0、TinyGo 0.40.1、固定 SDK v0.24.0 本地扩展。Kubernetes E2E 使用 kind-kind、Istio 1.13.5 和 proxyv2:1.13.5（Envoy 1.21.3-dev）；本地结果不等于私有生产镜像或生产容量验收。

make generate、make build、make wasm、make test。网关变更另运行 make k8s-test，完整具名 PASS、无跳过才是全套 E2E 通过，不能以 Job 成功代替。测试资源由 make k8s-clean 按所有权清理。

本地回归另包括 100 请求/并发 2、16k 合成输入/1k 输出及超过旧 60 秒边界的流，32 MiB 透传、响应大片拆分、ACK 停滞、连接重建、Observer 重启、共享额度/多 Worker/卸载释放。

容量工具和报告必须保留原始参数及失败，机器不足时不得降低目标后称容量通过。仅有本地环境无法证明生产 15c、原有约 12 GiB RSS 网关的最终容量。

按[功能规格的容量目标](../gateway-collection.md#11-容量与验收)单独验收 RSS 和采集完整率。
