-- Observer 直写时用持久卷来源 ID 和卷内记录 ID 定位事件。
-- 通过 Kafka 投递的事件继续使用 topic、分区和 offset。
ALTER TABLE metering.events_raw
    MODIFY COLUMN kafka_topic VARCHAR(249) NULL COMMENT '来源 Kafka topic，仅在通过 Kafka 投递时填写',
    MODIFY COLUMN kafka_partition INT NULL COMMENT '来源 Kafka 分区号，仅在通过 Kafka 投递时填写',
    MODIFY COLUMN kafka_offset BIGINT NULL COMMENT '消息在来源分区中的 offset，仅在通过 Kafka 投递时填写',
    ADD COLUMN observer_source_id CHAR(32) NULL COMMENT 'Observer 持久卷的来源 ID',
    ADD COLUMN observer_record_id BIGINT NULL COMMENT '该持久卷内的 SQLite 记录 ID';

CREATE TABLE IF NOT EXISTS metering.observer_ingest_rejections (
    record_date DATE NOT NULL COMMENT '记录写入本地队列的日期（北京时间）',
    observer_source_id CHAR(32) NOT NULL COMMENT '保存在 PVC 上的来源 ID',
    observer_record_id BIGINT NOT NULL COMMENT '该持久卷内的 SQLite 记录 ID',
    payload_hash CHAR(64) NOT NULL COMMENT '被拒收的原始事件的摘要',
    reason VARCHAR(128) NOT NULL COMMENT '事件未通过校验的原因码',
    record_at DATETIME(3) NOT NULL COMMENT '记录写入本地队列的时间（北京时间）',
    ingested_at DATETIME(3) NOT NULL COMMENT '确定本批记录范围的时间（北京时间）'
)
UNIQUE KEY(record_date, observer_source_id, observer_record_id, payload_hash)
COMMENT '记录 Observer 直写时未通过校验的事件及原因'
PARTITION BY RANGE(record_date) ()
DISTRIBUTED BY HASH(observer_source_id) BUCKETS 8
PROPERTIES ("enable_unique_key_merge_on_write" = "true",
            "dynamic_partition.enable" = "true",
            "dynamic_partition.time_unit" = "DAY",
            "dynamic_partition.time_zone" = "Asia/Shanghai",
            "dynamic_partition.start" = "-400",
            "dynamic_partition.end" = "2",
            "dynamic_partition.prefix" = "p",
            "dynamic_partition.create_history_partition" = "false");

CREATE TABLE IF NOT EXISTS metering.observer_batch_receipts (
    observer_source_id CHAR(32) NOT NULL COMMENT '保存在 PVC 上的来源 ID',
    batch_id CHAR(64) NOT NULL COMMENT '由固定批次内容生成的 ID，重试同一批次时保持不变',
    first_record_id BIGINT NOT NULL COMMENT '本批第一条记录在本地队列中的 ID',
    last_record_id BIGINT NOT NULL COMMENT '本批最后一条记录在本地队列中的 ID',
    notification_count BIGINT NOT NULL COMMENT '本批已确认的日期通知数',
    notification_digest CHAR(64) NOT NULL COMMENT '本批已确认的日期通知集合的摘要',
    confirmed_at DATETIME(3) NOT NULL COMMENT '确定本批记录范围的时间'
)
UNIQUE KEY(observer_source_id, batch_id)
COMMENT '记录 Observer 已完成直写的批次，供恢复时核对'
DISTRIBUTED BY HASH(observer_source_id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");
