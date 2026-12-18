# 北京时间业务日历验证记录

2026-11-24 验证了业务日期切换到北京时间（`Asia/Shanghai`）后的写入与汇总行为。数据库和集群检查均使用临时隔离资源，未部署或修改生产库。

## 实现口径

- Consumer 根据请求开始时间计算北京时间 `request_date`；拒收记录的日期、数据保留期限、日/月汇总和历史回填也统一按北京时间计算。
- Unix 毫秒时间戳保持原值；Doris SQL 会话、Stream Load、动态分区与数据库审计 `DATETIME` 统一使用北京时间。标准日志时间和 Kubernetes Lease 的 RFC3339 时间继续使用 UTC 表示。
- 保留前 12 个完整北京时间自然月及当前月。无论进程的 `TZ` 如何设置，日期归属和窗口边界一致。
- usage-worker 每天北京时间 01:00 执行，先刷新昨日，再刷新所属月份。兼容 Kubernetes 1.22，不使用 `spec.timeZone`；在 UTC 控制面上采用 `0 17 * * *`。
- 按空库初始化，不转换旧 UTC 数据。初始化工具检查已有对象和列，也检查两张动态分区表的时区；发现旧 UTC 结构时在执行 DDL 前拒绝。
- 维持现有副本、分桶、Kafka 策略及请求视图的跨日期冲突检查。

## 验证结果

| 检查 | 结果与范围 |
| --- | --- |
| `make test` | 通过；121 个 Python 测试，以及主模块和插件的 Go 竞态测试 |
| `make summary-test` | 通过；使用真实隔离 Doris 4.1.3，覆盖日/月汇总、北京午夜相邻毫秒、北京月初 01:00、重放及恢复 |
| 进程时区独立性 | 在 `TZ=UTC` 和 `TZ=America/Los_Angeles` 下分别执行 statwindow、config、events、consumer、summaryworker 五个包的测试，全部通过 |
| 初始化 Job | 在真实隔离 Doris 连续执行两次成功；将已有表分区时区改为 UTC 后，列布局不变也会在 DDL 前拒绝 |
| 字段字典 | 根据新建隔离库的实际元数据重新生成，与初始化定义一致 |
| Kubernetes 服务端 dry-run | usage-worker 的 ConfigMap、ServiceAccount、Lease、Role、RoleBinding、CronJob 全部通过 Kubernetes 1.22 服务端校验 |
| `make k8s-test` | 完整执行通过；29/29 个集成测试 PASS，0 FAIL、0 SKIP；7 类 ECDS 故障场景完成，既有网关状态未改变 |
| 资源清理 | 临时 Doris 容器和本次 Kubernetes 测试命名空间均已删除，诊断文件保留 |

Kubernetes 验收使用 `kind-kind`、Kubernetes 1.22.17、Istio 控制面 1.13.5 和测试代理 `istio/proxyv2:1.14.6`。

最终运行 ID 为 `7e16853f0340`，命名空间为 `metering-wasm-beijing-mwul6u9v`。

## 查询计划

真实 Doris 中写入跨日期数据后，对北京时间日期等值过滤执行 `EXPLAIN`，共存在 5 个测试日期分区：

| 对象 | 扫描计划 |
| --- | --- |
| `events_raw` | `partitions=1/5` |
| `usage_daily_mv` | `partitions=1/5` |
| `requests` | 三个扫描节点分别为 `partitions=2/5`，保留原有跨日期冲突检查结构 |

业务日期在写入时计算，查询按日期列过滤，无需在每行过滤条件中转换时区。以上只证明当前查询计划的分区裁剪；本次未进行生产负载或修改前后的延迟、吞吐量对比压测。

## 测试探测地址修正

首次完整集群验收在下载 Wasm 的测试探测步骤遇到 `wget: bad address`。同一 Pod 内 `nslookup` 能解析完整 Service 域名，使用同命名空间 Service 短名也能下载；诊断显示该测试镜像的解析受 `ndots`、搜索域及外部 DNS 失败影响。

仅将测试探测 URL 改为同命名空间的 `llm-token-stats-observer` 短名；业务 Envoy 地址、mTLS、下载摘要和测试断言保持原有要求。修正后重新完整执行 `make k8s-test` 并通过，未将前后两次的部分结果拼接为通过。

## 证据与验证边界

验收副本位于 `dist/beijing-calendar-evidence/`，包括 `result.json`、`integration.log`、`versions.json`、`ecds-faults.result.json`、完整测试日志、首次 DNS 失败日志及三个带数据的查询计划。

最终集群运行的原始诊断位于 `.tmp/k8s-collection/kind-kind/metering-wasm-beijing-mwul6u9v/7e16853f0340/`，清理记录为同命名空间目录的 `state.json`。

Cron 的北京时间对应关系已通过配置测试和服务端校验；本次未等待真实北京时间 01:00 触发。隔离环境的功能与故障回归通过，不代表生产容量或生产 G0–G5 验收完成。
