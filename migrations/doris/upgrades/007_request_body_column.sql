-- 执行后检查 events_raw 的列变更完成，再执行 008。
ALTER TABLE metering.events_raw MODIFY COLUMN event_json COMMENT '通过契约校验的规范事件 JSON，用于重放和冲突核验，包含配置选中的请求正文字段';
ALTER TABLE metering.events_raw
    ADD COLUMN request_body MAP<STRING, STRING> NULL COMMENT '请求开始事件按 Observer 选择器提取的请求正文字段，键为配置别名，值为截断后的文本；无有效项为 NULL' AFTER request_model;
