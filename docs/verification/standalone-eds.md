# 独立 Envoy 上游热更新验证

2026-12-17，隔离集群 `kind-kind`，Kubernetes 1.22.17，Envoy 1.40.2，llm-d-router v1.1.0。使用当前工作区构建的网关镜像。未做生产验收、跨网连通性测试或容量压测。

## 实例级探针

使用当前 Discovery 网关镜像和原独立包的镜像名称、Redis 清单，在 kind-kind 重新渲染两个池。19 个用例均输出 PASS，清单见[独立 Envoy 端到端测试](../testing-guide.md#独立-envoy-端到端测试)。

- `TestStandalonePerEndpointProbes` 在同一池为一个 Pod 设置 TCP 检查，为外部 IPv4 规则设置 HTTP 检查。外部地址由集群内测试实例模拟，业务监听 8123，探针使用 8181 的 /ready，间隔 1 秒，超时 500 毫秒，连续成功 2 次、失败 3 次切换状态。
- TCP 检查指向未监听的 8182 时，该 Pod 的业务端口 8000 可用但不接流量。HTTP 也失败后空池返回 503。仅将 TCP 探针端口改为 8181 后，该 Pod 恢复转发。HTTP 仍失败时禁用其探针可恢复转发，重新启用后继续摘除，HTTP 恢复后重新入池。
- 同轮检查非法配置保留、ConfigMap 删除与重建、SSE 排空及网关 Pod UID 和重启计数。探测在独立 Discovery 中完成。网关和 EPP 分别更新 models.yaml 和 endpoints.yaml。

本地诊断目录为 `dist/e2e/metering-wasm-envoy-ffac4817/`。

### Helm 独立探测端口

在 `metering-wasm-envoy-7988dd8b` 使用 Helm 渲染单副本清单，业务端口固定 8111。只修改 `health_check.port`，从 8181 切到未监听的 8112，再改回 8181。分别验证业务 200、503、200，期间网关 Pod UID 不变。诊断见 `dist/e2e/metering-wasm-envoy-7988dd8b/`。

双池测试和 Helm 检查使用网关镜像 dbe4fed434c5。重新打包生成的网关镜像为 79985a5ecaf2，逐个提取后，Discovery 和三个 Wasm 的 SHA-256 与测试镜像一致。

## 旧版池级探针验证记录

以下记录对应迁移前的实现，当前配置见[实例健康检查](../standalone-deployment.md#实例健康检查)。

### 双池测试

`make k8s-test-standalone` 使用启用 EPP 的独立包镜像列表与 Redis 清单，按测试脚本重新生成双池资源。A 池不配模型探针，B 池使用 HTTP /health。18 个用例逐项通过，网关 Pod 重启次数为 0。具体用例及复现命令见[测试手册](../testing-guide.md#独立-envoy-端到端测试)。

- `TestStandaloneMixedUpstreams` 验证按名选择的 Pod 端口 8000 与域名端口 9123 同时接收请求。域名指向隔离集群中的测试 Service，后端实际监听 8123。
- `TestStandaloneHealthRecovery` 让仍处于 Ready 的模型在 /health 返回 503，确认唯一实例被摘除，再恢复健康响应并验证转发。
- `TestStandaloneEDSHotUpdate` 验证 ConfigMap 修改、非法 YAML、删除、重建和显式空池。摘除时已有 SSE 收到完整结束标志，网关 Pod UID 和容器重启计数保持不变。
- 同轮验证 EPP 上下文过滤、Ready 变化、运行负载、异常正文、回退、重建恢复和单次采集。另覆盖并发、Token 配额、Doris 入库、Wasm 加载失败和 Redis 停机。

本地诊断目录为 `dist/e2e/metering-wasm-envoy-6911604b/`。

### Helm TCP 探针

独立渲染单副本 Chart，设置 `upstream.probe=tcp`，按 Pod 名选择实际监听 8111 的测试服务。业务请求返回 200。仅把 members 中的端口改为未监听的 8112，Envoy 管理接口 /clusters 对该地址显示 `/failed_active_hc`，业务请求返回 503。改回 8111 后恢复 200。该检查使用 Helm 渲染清单和 kubectl apply，未启动 EPP。

本地诊断目录为 `dist/e2e/metering-wasm-envoy-3d63f852/`，包含 clusters.txt、网关和 Discovery 日志。

### 构建核对

双池测试使用本地构建的网关，最终发行包另行构建。两个镜像 ID 不同，逐个提取后确认 discovery、gateway-observer-v1.wasm、rate-limiter-plugin.wasm 和 auth-plugin.wasm 的 SHA-256 全部一致。测试未在生产集群应用整份发行包。
