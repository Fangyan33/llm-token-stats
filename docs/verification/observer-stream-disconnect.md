# 重要修复｜Observer 断流后网关段错误和请求超时

**旧版采集插件可能中断业务转发。** 在 Istio 1.13.5 上复现了两种故障。

1. 已建立的观察流异常断开后，更新配置可能触发 Envoy 段错误。
2. Observer 没有健康端点时，新请求可能导致网关 Worker 卡死。

两种故障均发生在宿主内部，单靠 `fail_open: true` 无法保障转发。

本次修复同时调整采集插件的流清理和内置 SDK 的回调导出，无需升级 Istio 控制面、数据面或 Kubernetes。新增 `TestRemoteCloseRemovesHostStreamBeforeReuse` 覆盖远端关闭、资源释放和迟到回调，`make wasm` 检查采集产物没有重新导出两个空元数据回调。

2026-12-12 在 `kind-kind-k8s-1.22` 隔离命名空间测试。Kubernetes 1.22.17、istiod 和 proxyv2 1.13.5，Envoy 1.21.3-dev，两个 Worker，每 Worker 四条共享观察流。

使用仓库的测试网关、合成鉴权、SSE fixture 和真实 Observer，远程加载采集 Wasm。测试标签仅选择临时网关，渲染时使用 `--omit-proxy-match`，未更改默认版本匹配规则。

## 两条故障路径

- 基线 `5ca14b7` 先发 16 个 SSE 请求，确认观察流已建立。以 `--force --grace-period=0` 删除唯一的 Observer Pod。网关记录 gRPC 状态 13，约两秒后更新 ECDS 采集配置。日志先出现 `plugin_stopped`，随后出现 `Caught Segmentation fault` 和 `signal: segmentation fault (core dumped)`，网关重启一次。该次断流和崩溃之间有配置更新，未证明仅断流就必然崩溃。
- 对照[该镜像锁定的 Envoy 版本](https://github.com/istio/proxy/blob/725ec273d665639aa9f6e0e9014af562a457c2f4/WORKSPACE)，[Wasm 上下文](https://github.com/envoyproxy/envoy/blob/e2e40d8d667e1b7c752d27980307f22d9f73e9ee/source/extensions/common/wasm/context.cc#L1849-L1874)在远端关闭后可能保留未本地关闭的句柄。[异步 gRPC 实现](https://github.com/envoyproxy/envoy/blob/e2e40d8d667e1b7c752d27980307f22d9f73e9ee/source/common/grpc/async_client_impl.cc#L169-L221)会清理底层流，而上下文析构会对残留句柄调用 resetStream。回调内立即取消对应句柄后，同样断流和更新配置未再崩溃。悬空指针是结合源码和对照试验的判断，未用 ASAN 确认。
- 只修复句柄仍有风险。持续请求下强删 Observer，64 个 SSE 请求中 48 个超时。GDB 显示两个 Worker 均从 `sendNoHealthyUpstreamResponse` 同步进入 `onGrpcReceiveInitialMetadata`，停在 `doAfterVmCallActions`。移除 SDK 的两个空元数据导出后，[宿主跳过对应回调](https://github.com/proxy-wasm/proxy-wasm-cpp-host/blob/2be7a2800770cceb40c7a22cba342fde59d21e5e/src/context.cc)，消息和关闭回调仍保留。不要只移植其中一处修改。

## 复测步骤与结果

采集 Wasm 用 TinyGo 0.40.1 和 Go 1.25.0 构建，SHA-256 为 `294288d7a268652d9c56b1a16f7e3d7e83da32c3c3c819b7a48345ee54bf4264`。

核对下载文件与 EnvoyFilter 摘要、ECDS 订阅及采集事件后，在同一测试网关按以下顺序执行。每批并发 4，超时 3 秒，请求使用 fixture 的 `performance` 流式场景，校验 HTTP 200、上游请求体摘要、SSE 帧数、总用量 14 和末尾 [DONE]。

| 阶段 | 实测 |
| --- | --- |
| 开始发送后 0.5 秒强删 Observer Pod，持续到替代 Pod 就绪 | 96/96 |
| 切换采集配置，触发旧上下文清理 | 16/16 |
| Observer 缩到零，确认 Endpoints 为空 | 64/64 |
| 恢复一个副本，等待就绪后发送新请求 | 16/16 |

上述 192 个请求全部通过。测试网关 Pod 未更换，重启次数和两个 Worker 的 watchdog miss 均为零。恢复后从新 Observer 的 SQLite 待发队列核对到 16 条 `request_started` 和 16 条 `usage_observed`。

另按基线顺序复测一次，确认断流后更新 ECDS，旧插件退出，网关零重启，后续 16 个请求完整且再次产生两类事件各 16 条。

本次是本地单采集插件的定向故障注入，未运行全量 Kubernetes E2E、双插件 coexistence、Kafka/Doris 下游或生产 G0–G5 验收。Observer 不可用期间允许漏采。未覆盖任意宿主故障或其他 ECDS 崩溃路径。

## 发布注意事项

重新构建并发布携带新 Wasm 的 Observer，检查所有下载副本的摘要，再用同一产物渲染 EnvoyFilter。源码渲染器默认排除 1.13.x，隔离验证使用专属网关标签，确保实际加载新摘要并有采集事件。

旧 VM 如果已经经历断流，热更新销毁旧上下文本身仍可能触发旧缺陷。建议先在独立网关加载修复版并验证，切走旧实例流量并排空后再替换。单独重启 Observer 或只改 fail_open 无法修复已加载的旧 Wasm。
