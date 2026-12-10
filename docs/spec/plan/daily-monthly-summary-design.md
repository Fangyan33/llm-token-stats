# 日/月用量汇总实现

状态为已实现。行为及契约见[功能规格](../daily-monthly-summary-design.md)。

## 代码与迁移

[命令入口](../../../cmd/usage-worker/main.go) 装载配置并创建 Worker。[Worker.Run](../../../internal/summaryworker/worker.go) 负责租约、恢复及待处理日期编排，[刷新状态机](../../../internal/summaryworker/refresh.go) 负责提交任务、校验结果和确认通知。表、视图和协调表使用[初始化迁移](../../../migrations/doris/metering/)，运行入口见[协调与任务恢复](../../doris-summary-coordination.md)。

```text
Run:
    入口持有执行租约；按北京时间冻结本轮 today 和保留边界
    检查视图定义，恢复上轮任务并清理过期分区
    对有完整源覆盖且需要更新的日期:
        冻结通知集合 → 提交或恢复 Doris 日任务 → 校验并确认
    对日覆盖完整且版本变化的月份:
        冻结日版本 → 提交或恢复 Doris 月任务 → 与日合计对账
```

两层视图均 BUILD DEFERRED、REFRESH AUTO ON MANUAL、use_for_rewrite=false。定义不使用 CURRENT_DATE()，不启用 ON COMMIT 或 Doris 定时任务。Worker 只向显式的已结束日期分区提交刷新，月任务直接读取日物化视图。

正常执行优先昨日所在月份，再按时间处理历史通知和停机遗漏；回填模式按月顺序执行。本轮固定北京时间今日，即使跨午夜也不扩大计算范围。当日和未来日期可以有空分区元数据，但不执行它们的计算。

日任务先持久保存精确通知集合，再提交刷新；SQL 提交成功不等于刷新完成。核对 Doris 任务 ID、手动触发类型、目标分区、SUCCESS 以及 CompletedPartitions 后，校验指标并记录日成功状态。只有成功任务捕获的通知得到确认，新通知留给下轮。

月任务要求采集范围内该月截至昨日的日覆盖完整，保存日成功版本集合，刷新后逐维度、逐指标与日合计对账。日成功后退出或月失败，下轮仍由日版本变化发现月刷新需求。日/月不提供跨分区原子发布保证。

Doris 禁止在启用动态分区时手动删除，因此任务在清理单表期间暂停动态分区，退出时恢复自动创建；异常或崩溃后的下一轮也恢复该设置。

## 验证

`make test` 验证契约和单元/竞态测试；`make summary-test` 使用独立 Doris 库验证日/月嵌套、有效响应记录数、NULL/零、冲突撤回、空结果替换、自然月清理及任务恢复。`make k8s-test` 在 Kubernetes 验证采集真实链路及故障回归。生产资源、执行预算和 G0–G5 验收仍需在目标环境完成。
