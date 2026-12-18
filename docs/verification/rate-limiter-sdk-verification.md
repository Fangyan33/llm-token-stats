# 限流 Wasm 共享 SDK 与续租回归

2026-12-12，本地 kind 集群 `kind-kind-k8s-1.22`，Kubernetes 1.22.17、Istio 1.13.5，两个测试网关各两个 Worker。通过临时 kubeconfig 将同一集群映射为测试脚本要求的 `kind-kind`。使用 Go 1.25.0、TinyGo 0.40.1。测试镜像内限流 Wasm 与本地构建产物的 SHA-256 均为 `64e678ceaa8621cca4047c046ff27b0164088b78136c65c203302276a446f4d3`。

## SDK 与调度

- 两个插件模块的 `go list -m` 均解析到 `third_party/proxy-wasm-go-sdk` 的本地 v0.24.0 修复版。限流仍通过 HTTP 调用 Counter Service。
- TinyGo/Wasm 对照探针模拟宿主使用 malloc 分配缓冲区，分别读取 HTTP 调用响应、请求头和属性，共 24 次，每次 16 KiB。释放 Go 引用并触发 GC 后，上游原版的 C 引用数从 1 增至 25，本地修复版保持 1。该结果仅验证引用释放，不能推算网关实际 RSS。
- `TestTokenWatchdogRestoresRootBeforeRenewal` 模拟 Token 回调丢失，同一轮 Tick 启动并发申请并续租另一条流，验证请求归属、Root 恢复和迟到拒绝无效。`TestLeaseScheduleHandlesPendingExpiryAndReplacement` 验证续租未返回时仍会过期，替换和释放不会遗留调度项。
- `make test` 与 `make wasm` 通过，包括两插件 ABI 与宿主缓冲区所有权检查。

## 真实网关测试

首次加载时，测试网关将完整服务域名解析到了集群外地址。测试 Pod 设置 `ndots:4` 后恢复正确解析。Counter Service 滚动重启时还遇到转发连接指向旧 Pod、Pod 就绪早于 Service 恢复的问题。测试入口改为选择存活 Pod，并从故障代理探测 Service 的健康接口。只在滚动重启准备阶段等待，不重试业务请求或限流调用。

完整限流 E2E 使用 `scripts/k8s_rate_limiter.py`，含故障 Wasm。补充 Service 就绪检查前有 5 项失败，最终重跑 74 项全部通过。

- **CS（13）** 服务配置CRUD、槽位占用查询、服务规则导入脚本、分页列表、新契约输入校验、规则优先级与独立额度池、TTL续约释放、无法识别目标放行、分时规则校验与共享前置、共享删除与独立写入竞态、并发申请独立与共享槽、最大整数额度往返、重复续约与释放竞态。
- **GW（18）** 真实路由目标与短名FQDN、跨域名共享及长请求续约、服务端口默认额度、独立槽满后借用共享槽、东八区跨午夜分时边界、时段降额后原槽续约、启动孤立规则告警与补齐恢复、单连接HTTP2并发流、服务命名空间端口隔离、subset及加权路由、服务规则热更新、损坏规则fail-open、无上游路由目标放行、上游错误原样透传、APIKey有序候选、APIKey空配置、APIKeyAuthorization、APIKey策略与故障放行。
- **FILTER（6）** 省略列表跳过限流、空列表跳过限流、匹配Host进入服务限流、未命中零限流调用、匹配域名共享额度、非法配置故障放行。
- **FAULT（36）** acquire-503、acquire-500、acquire-invalid、acquire-timeout、acquire-empty、acquire-null、acquire-missing_allowed、acquire-unknown_denial、acquire-internal_error、acquire-invalid_config、acquire-api_key_disabled、acquire-config_not_found、acquire-oversize、release-503、release-invalid、release-timeout、renew-503、renew-invalid、renew-missing、Redis停机CounterService响应、Redis停机网关放行、Redis不可用时冷启动下载服务、故障恢复、load-missing_cluster、load-connection_refused、load-dns_failure、load-bad_sha、load-http_404、load-http_timeout、load-invalid_module、load-invalid_config、load-missing_runtime、load-fail_config、load-trap_request、load-trap_response、load-冷启动无下载源。
- **ENV（1）** 原有资源配置保持。

另以临时测试脚本在两个测试网关同时启用 Token 与并发限流。真实 Counter Service 与 Redis 配置零 Token 额度，缺用户头返回 400，有用户头返回 429。故障代理将 Token 检查延迟 2 秒，超过 200 ms 调用超时。无并发占用时 SSE 返回 200 并收齐 [DONE]，占满后仍按并发策略返回 429。Counter Service 缩至零副本时两个网关均完整透传 SSE，恢复后等待服务链路就绪，再验证两个网关均重新返回 429，网关容器重启次数均为零。该定向测试独立于上述 74 项。

本轮未执行采集与限流双插件 coexistence、生产 G0–G5 或长期 RSS 压测。限流 SDK 和调度代码的更新需要重新发布限流 Wasm，并同步更新下载文件和 EnvoyFilter 摘要。
