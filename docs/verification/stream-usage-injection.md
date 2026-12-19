# 流式用量注入验证记录

2026-12-19 在本地 Kind 集群 `kind-kind-k8s-1.22` 验证。Kubernetes 1.22.17，Istio 和临时测试代理均为 1.13.5。使用 Go 1.25.0、TinyGo 0.40.1，Observer Wasm SHA-256 为 `9b151ca170baaad65bab732502cfbaf54d95ab931198605dab9aee368cf38243`。

**最终结果**　Istio 双插件共存完整组通过 18 个场景，Doris 冷启动专项通过 11 个场景。两轮各有两个网关副本，均未重启。本轮调整限于测试环境和脚本。

## 通过的检查

- `make test` 和 `make wasm` 通过。单测覆盖开关组合、Pod 额度耗尽、读写失败、超时恢复、断连和 trailers。
- 独立 Envoy Chart 的严格 lint 和 13 项测试通过。独立 Envoy 1.40.2 的 6 项测试通过，包括 `test_stream_usage_injection` 对单片、分片、超时、512 KiB 和多 1 字节的检查。
- 定向集成用例 `TestStreamUsageInjection` 的 `single`、`split`、`timeout`、`explicit_false`、`oversize` 全部通过。测试代理使用本地 Wasm，开启正文采集和注入。模型模拟服务返回的正文摘要与预期一致，SSE 只在收到有效的用量选项时返回用量。
- 在两个隔离的 Istio 网关副本上挂载本地采集和限流 Wasm，单独调用 `check_stream_usage`。两个副本各验证一次缺失时注入和一次保留显式关闭，4 个请求均返回 200 且 SSE 用量符合预期。

## 首轮共存检查及后续排查

- 完整 `coexistence` 组在 ECDS 热更新时中断。两个测试网关都重启，前一实例的日志包含 `Caught Segmentation fault`，栈顶为 `Envoy::Filter::FilterConfigSubscription::onConfigUpdate()`。当时还未执行流式注入用例，未确定崩溃根因。
- `coexistence --quota-management-only --observer-output-mode doris` 冷启动时，两个副本均出现远程 Wasm 下载失败，等待预期 400 超时。改挂本地文件后配额检查仍超时。该轮注入检查单独执行。
- 本机通过临时测试入口适配含点号的 Kind 名称，并按本机架构向节点导入镜像。诊断保留在本地 `.tmp/k8s-collection/`。本次未执行生产 G0–G5 验收、持续内存压测或 VM 崩溃恢复测试。

### 2026-12-19 复测

两项异常均来自 Istio 网关。独立 Envoy Chart 使用镜像内的 Wasm，并通过 `127.0.0.1` 访问同 Pod 的 Counter Service。独立模式的 6 项测试没有覆盖 Istio 的 ECDS 热更新流程。

**配额冷启动。** 在隔离网关关闭注入、挂载本地 Wasm 后复现。Counter Service 直连接口返回 `missing_user_id`，但两个网关都返回 HTTP 200。测试超时指 90 秒内未等到预期的 HTTP 400。默认 `ndots:5` 下，四个点的服务域名先追加搜索域。带尾点查询得到 Service IP `10.96.146.57`，普通查询和 Envoy 的 STRICT_DNS 端点均为 `198.18.0.73`，请求错误后限流放行。诊断编号 `11d4763ba406`，取证后主动结束对照。

仅将测试网关设置为 `ndots:4`，恢复远程下载、启用注入，两个副本的限流端点均与新命名空间的 Service IP 一致。每个副本两次 Wasm 下载成功、零次失败。Doris 直写冷启动专项通过 10 项配额检查和 1 项注入检查，覆盖 400、跨副本 429、重置、Counter Service 和 Redis 故障放行与恢复，两个网关零重启。诊断编号 `b4e617045208`。

**热更新。** 修正 DNS 后，Kafka 完整组通过 `limiter_first`、`limiter_disabled`、`observer_first`、`observer_disabled`。再次应用采集 EnvoyFilter 时，原网关在 `FilterConfigSubscription::onConfigUpdate()` 崩溃，新扩容副本未重启。诊断编号 `ec06d3e82f7d`。对比 `ecds-loaded.json` 和 `filter-timeline.txt`，脚本先恢复了原网关已使用的订阅名，尚未切换到新的订阅。此时还未执行流式注入或 Observer 停机测试。此前提交 `e25307d` 的[断流修复](observer-stream-disconnect.md)仍在，不足以解释这次订阅更新堆栈。

### 订阅与策略隔离后的完整回归

测试脚本原来先用保存的配置重新创建 EnvoyFilter，再通过 Reloader 换订阅名。第一次提交时旧订阅就可能被激活。现在每次热应用前复制配置，让 `EXTENSION_CONFIG` 与 `HTTP_FILTER` 使用同一个新名字，保留 Kubernetes 对象名、Wasm 配置和后续显式重推。对照轮 `32e34090b58c`、脚本复测轮 `9ea972a22b83` 都通过了恢复 Observer 和限流配置切换，未观察到网关重启。该结果支持规避旧订阅复用，不能确定 Envoy 原生崩溃的底层原因。

两轮都在配额重置之后等待并发拒绝时中断。脚本重建了 Token 规则并检查累计清零，却将该规则留给后续无用户头的并发探测。Doris 记录中 400 持续增加，429 未增加。按策略顺序，缺少身份会在申请并发槽之前返回 400。现在验证完重建即删除这一条测试规则，仍要求两个副本实际返回 429。

最终 Kafka `coexistence` 完整组（`4a92e603f286`）通过 18 个场景，共记录 43 个业务验证请求。覆盖两种加载顺序、单插件停用与恢复、Token 跨副本扣费、流式注入、用户头配置异常与恢复、配额重置、Counter Service 和 Redis 停机与恢复、Observer 停机下的拒绝与放行、Observer 恢复及独立 Host 匹配。既有网关未变化。未指定旧版升级镜像，未验证历史版本原地升级。

上述修正未修改生产部署模板、Envoy 二进制或独立 Envoy 的加载逻辑。历史核对见[独立推理池的 Istio 回归记录](standalone-inference-pool.md#istio-回归及边界)。
