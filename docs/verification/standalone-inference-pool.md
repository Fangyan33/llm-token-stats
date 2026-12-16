# 独立 Envoy 第一步验证记录

2026-12-15，基于工作区 `98b386de1576` 加本次未提交修改。使用本机 kind-kind、Kubernetes 1.22.17、linux/amd64。测试集群已有 Istio，独立模式在关闭注入的隔离命名空间运行。部署和复测分别见[部署手册](../standalone-deployment.md)和[测试手册](../collection-testing.md#独立-envoy-端到端测试)。

## 构建与离线制品

- `make test` 通过，包含 142 项 Python 测试、Go 主模块和两个插件模块。两个 Wasm 通过 ABI 检查。
- 分别生成 envoy 和 istio 包。两包均通过 SHA256SUMS、Wasm 摘要比对和基础清单 kubectl 客户端试运行。逐个比对 images.tar 中的镜像配置摘要、manifest.json 和本机镜像 ID。
- 默认归档中，Istio 包保留四个项目镜像、采集 EnvoyFilter 和可选限流 EnvoyFilter。独立包另含内置双 Wasm 的 Envoy 1.40.2，无 EnvoyFilter。用归档对应的 Envoy 校验实际 ConfigMap 中的 envoy.yaml，结果为 OK。

## 独立网关

最终运行 `make k8s-test-standalone PACKAGE_DIR=dist/package` 返回 0。诊断目录为 `dist/e2e/metering-wasm-envoy-ae12b09a/`。使用包内版本的镜像、Redis 清单和同一渲染器生成两个双副本测试池，Observer 刷新间隔缩短到 1 秒。共用测试专用 Redis 和 Doris。合成模型以 Pod 名标记响应。

| 用例 | 实测通过的断言 |
|---|---|
| TestStandaloneForward | 不同池请求命中各自模型，上游 503 原样返回 |
| TestStandaloneQuotaAndDrain | 一个副本占用唯一并发槽，另一个副本返回 429，其他池可转发。摘掉最后一个实例后 SSE 仍收到 DONE，空池收敛后返回 503，重新打标后恢复 |
| TestStandaloneTokenQuota | 指定 Key 的零额度规则返回 429，其他池仍转发 |
| TestStandaloneDoris | 在同一张 events_raw 表查到三个网关实例的 usage_observed，输入 2、输出 3 |
| TestStandaloneWasmMissing | 两个 Wasm 路径均不存在，两个 ECDS 更新被拒绝，业务仍命中模型 |
| TestStandaloneWasmInvalid | 两个 Wasm 均替换为无效文件，两个 ECDS 更新被拒绝，业务仍命中模型 |
| TestStandaloneRedisFailure | Redis 停机后，先前被拒绝的请求重新命中模型 |

早期测试发现 DNS 搜索路径造成超时，改用绝对域名。请求头阶段读取 cluster_name 失败会跳过限流，独立网关为此从受信任的 VM 配置提供固定池身份。构建与集群验证并行期间还出现过 API 连接中断，清理后串行复测通过。最终运行各 Pod 诊断快照中重启次数均为零，命名空间已清理。

## Istio 回归及边界

Istio 1.13.5 的完整 coexistence 专项未通过。默认设置下重推 ECDS 时网关重启，读取管理端统计失败。仅对临时测试网关设置 ndots=1 后，limiter_first、limiter_disabled、observer_first、observer_disabled、observer_restored 通过，随后更新限流配置时再次发生连接重置。内核日志在相应时间记录 Envoy 段错误。原版本已有[同类风险记录](../collection-testing.md#kubernetes-端到端测试)，未确定此次崩溃的具体触发机制。未将临时 DNS 调整写入 Istio 包。

在同一隔离环境另跑 `coexistence --observer-output-mode doris --quota-management-only` 冷启动专项。默认 DNS 下等待配额决策超时，检查时限流 Cluster 无地址。仅对测试网关设置 `ndots=1` 后，两个 Wasm 下载成功，10 项配额检查全部通过，包含 Counter Service 和 Redis 停机放行及恢复。诊断编号为 `8050ff83c5a2`。测试命名空间均已删除。该专项不覆盖上面的热更新失败。

本次独立模式未覆盖 Kafka 投递、宿主进程崩溃、生产容量或生产 G0–G5 验收。EPP 留到第二步。

## 第二步 EPP 验证

2026-12-15，在工作区 `0c396af6aef5` 加本次修改上运行。使用 Envoy 1.40.2 和 llm-d-router endpoint-picker v1.1.0，测试集群仍为 kind-kind Kubernetes 1.22.17。使用两个独立的单副本 EPP，与每池两个网关分开部署，关闭 Istio 注入。网关通过模型 Headless Service 发现成员，EPP 使用同一组 Pod 标签。未安装推理 CRD。集群使用合成模型提供的可控 vLLM 格式指标，未接入真实 GPU。

- `make test` 通过，包括 144 项 Python 测试。两个 Wasm 的 ABI 检查通过。
- 离线包 `dist/package-epp` 的 SHA256SUMS、两个 Wasm 摘要、images.tar 中六个镜像配置的 SHA-256 和本机镜像 ID 均核对一致。使用包内镜像对 ConfigMap 中的 envoy.yaml 运行 `--mode validate` 通过。跨命名空间资源在 Kubernetes 1.22 上通过服务端 dry-run，运行时双池测试使用同一命名空间。
- 在真实 Envoy 上使用模拟选址响应测试 45 字节、1500000 字节、8 MiB 和 9 MiB 的请求，均原样到达模型。模拟选址服务无响应时，45 字节与 1500000 字节请求分别在约 2.01 秒和 2.03 秒后成功回退。该测试模拟网关本机选址调用超时，未模拟所有 gRPC 故障。
- `make k8s-test-standalone PACKAGE_DIR=dist/package-epp` 第一轮 14 项通过，退出码 0。诊断目录为 `dist/e2e/metering-wasm-envoy-b85da18c/`。Doris 初始化在首份磁盘报告前尝试建表，重试 3 次后成功。测试脚本随后增加了实际可用磁盘容量检查。
- 同一制品复测 14 项全部通过，退出码 0，无跳过。诊断目录为 `dist/e2e/metering-wasm-envoy-3f42ffae/`。Doris 初始化一次完成，清理前快照的所有容器重启次数均为 0。两轮隔离命名空间及前期联调命名空间均已清理。

除第一步七项断言外，还核对以下结果。

| 用例 | 通过条件 |
|---|---|
| TestEPPContextAcrossGateways | 两副本交替提交短、长输入，命中各自标签范围的模型，伪造目标和优先级头未透传 |
| TestEPPReadiness | 令短输入实例失去 Ready 后转至可用实例，恢复就绪后再次按长度选择 |
| TestEPPRunningRequests | 上下文范围相同时，两个网关共 16 次请求连续选择运行数为 0 的实例，另一实例上报 20 |
| TestEPPInvalidPayload | 调度请求携带无效 JSON，两个网关的模型端仍收到原始正文 |
| TestEPPFallback | 关闭调度器期间已开始的 SSE 完成，调度器删除后仍可命中同池的两个实例 |
| TestEPPRecovery | EPP 恢复后两个网关重新选择低负载实例 |
| TestEPPSingleObservation | 选址与回退各发一个带独立标识的请求，每个请求各有两个事件类型、一个 observation_id |

范围不含 Flow Control 排队、认证优先级、语义选模、单独控制 KV Cache 或排队指标的对比测试及生产容量验收。模型授权和硬性上下文限制须在回退池内成立。
