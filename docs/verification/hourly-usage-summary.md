# 小时用量汇总验证

2026-12-24 使用 Go 1.25.0、Docker 单节点 Apache Doris 4.1.3 和隔离测试库执行。

| 检查 | 结果 |
| --- | --- |
| `make test` | 通过。包含 179 个 Python 用例、契约校验和 Go 竞态测试。静态清单和发行包均检查每小时调度及 `--scheduled`。 |
| `make summary-test` | 通过。`TestHourlyCoverage` 覆盖整点、跨年和非法覆盖范围。`TestDorisNestedSummaries` 耗时 36.59 秒。 |
| 迁移 | 用改动前的初始化 SQL 建立存量库，写入一条日状态并连续执行两次 010。状态仍在，新库和升级库均通过字段、类型及注释校验。 |
| 查询 | 在新库运行 `scripts/sql/query_usage_mv.sql` 成功。集成测试用合成数据检查查询视图返回的分小时记录数。 |

集成测试将 Worker 时钟设为北京时间 02:00，验证补跑每日任务、01:59:59.999 的请求可查且 02:00 的请求暂不可查。03:00 刷新后可查上一小时及迟到数据，日版本不变。模拟当日小时任务在发布前中断后，按 Doris 任务 ID 恢复覆盖。另验证跨月午夜、01:00 日月对账、冲突撤回、回填清空旧分组与保留窗口。

本次未在 Kubernetes 等待实际 CronJob 触发，未测生产容量、长时间回填对调度的影响或生产 G0–G5。

## 刷新权限故障复现

使用独立 Doris 4.1.3 容器和受限测试账号，仅允许读取计量库和写入刷新状态及任务表。在已完成当日调度的条件下运行 `usage-worker --once --scheduled`。旧代码在 REFRESH 收到 1105/HY000 后继续轮询，约 8 秒后报 `refresh_task_missing_retry_next_run`。新代码对同一任务返回 `refresh_create_priv_denied`。仅增加该账号对 `usage_hourly_mv` 的 CREATE_PRIV 后重跑，原刷新 ID 的状态变为 SUCCEEDED。另用不存在的分区直接执行 REFRESH，同样收到 1105/HY000。两类错误的区分与脱敏由 `TestRefreshRefusal` 覆盖。完整 `make test` 和 `make summary-test` 通过。未连接远程生产环境。

## root 账号升级复测

使用隔离单 FE Doris 4.1.3，以小时汇总改动前的初始化脚本创建空库，为原始表加入 2026-12-21 至 23 日的历史分区，执行 010 后以 root 运行 `--once --scheduled`。北京时间 12 月 24 日当轮完成 4 个小时汇总日分区、3 个日分区和 1 个月分区。随后仅为原始表补建 12 月 20 日分区，确认小时视图中还没有对应分区，指定该分区刷新仍得到 SUCCESS 和匹配的 CompletedPartitions。该结果只验证单 FE 空分区行为，无法确定生产环境的错误原因。

## 重建物化视图后恢复旧月任务

本地单 FE Doris 4.1.3 使用 root，先从 2026-12-23 开始采集，模拟 12 月月任务已有 TaskId 但未确认成功。执行 009 后保留未决任务，将采集起点设为 2026-12-24。旧恢复逻辑在 8241 ms 后返回 `refresh_task_missing_retry_next_run`，第二、三次运行均在恢复阶段返回 `summary_input_changed`。

同一隔离库换用修复后的 Worker，原任务保留为 `FAILED / stale_month_inputs`。同轮完成 12 月 24 日小时刷新，总耗时 2668 ms。未删除任务或通知记录。生产环境重建方式、日状态与实际任务 ID 未核实。

`make test` 通过（含 179 个 Python 测试）。`make summary-test` 通过，扩展后的 `TestDorisNestedSummaries` 用时 46.96 秒，覆盖有效部分月份正常恢复、009 清空状态后不重提失效任务、同轮小时刷新、回填重建以及保留更新的月成功版本。诊断保存在本地 `.tmp/refresh-diagnostic/`。
