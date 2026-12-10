# 请求级 TTFT 与 TPOT 实现

状态为已实现。行为及契约见[功能规格](../request-performance.md)。

## 从回调时间到明细视图

- [Wasm 正文回调](../../../plugins/gateway-observer/main.go) 在拆片前取一次微秒偏移，写入同批回调产生的 `BodyChunk`。Observer 在将该片交给 SSE 解析器前设置其时间。
- [Chat Completions 解析器](../../../internal/adapters/chatcompletions/timing.go) 用完整 SSE 事件的结束片段时间识别有效生成内容。只保留首末两个偏移及时间失效标记。
- [事件类型](../../../internal/events/) 只在结果事件保存时间事实，[Doris 初始化 SQL](../../../migrations/doris/metering/001_init.sql) 计算明细视图列，并按请求级冲突状态投影到请求视图。

```text
完整 SSE 事件:
    若事件包含有效生成内容且时间仍可靠:
        首时间为空则记录首时间
        更新末时间
时间缺失、负值或倒退:
    保留已取得的首时间，清空末时间并停止推进
结果事件入库:
    视图按各自的空值条件计算 TTFT、TPOT
```

验证多片同一时刻、跨回调事件、无生成内容、时间倒退、缺 End、用量缺失或冲突，以及请求级冲突时两列清空。运行记录见[性能指标验证](../../verification/request-performance-verification.md)。
