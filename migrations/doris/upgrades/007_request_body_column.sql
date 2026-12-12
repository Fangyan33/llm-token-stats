-- 为 events_raw 添加请求正文字段。请等待列变更完成，再执行 008 更新明细视图。
ALTER TABLE metering.events_raw MODIFY COLUMN event_json COMMENT '通过校验的规范化事件 JSON，用于重放和核对冲突。包含按配置提取的请求正文字段';
ALTER TABLE metering.events_raw
    ADD COLUMN request_body MAP<STRING, STRING> NULL COMMENT 'Observer 按配置从请求正文提取的字段，仅用于开始事件。键为配置别名，值为按长度限制截取的文本，无有效字段时为 NULL' AFTER request_model;
