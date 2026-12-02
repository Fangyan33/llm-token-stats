-- Direct ingestion uses per-PVC source coordinates. Kafka coordinates remain
-- available on Kafka-ingested records.
ALTER TABLE metering.events_raw
    MODIFY COLUMN kafka_topic VARCHAR(249) NULL COMMENT 'Kafka topic，仅 Kafka 投递填写',
    MODIFY COLUMN kafka_partition INT NULL COMMENT 'Kafka 分区，仅 Kafka 投递填写',
    MODIFY COLUMN kafka_offset BIGINT NULL COMMENT 'Kafka offset，仅 Kafka 投递填写',
    ADD COLUMN observer_source_id CHAR(32) NULL COMMENT 'Observer 持久卷来源 ID',
    ADD COLUMN observer_record_id BIGINT NULL COMMENT '来源卷内 SQLite 记录 ID';

CREATE TABLE IF NOT EXISTS metering.observer_ingest_rejections (
    record_date DATE NOT NULL COMMENT '北京时间落盘日期',
    observer_source_id CHAR(32) NOT NULL COMMENT 'PVC 中持久化的来源 ID',
    observer_record_id BIGINT NOT NULL COMMENT '来源卷内的 SQLite 记录 ID',
    payload_hash CHAR(64) NOT NULL COMMENT '原始事件摘要',
    reason VARCHAR(128) NOT NULL COMMENT '拒绝原因码',
    record_at DATETIME(3) NOT NULL COMMENT '北京时间落盘时间',
    ingested_at DATETIME(3) NOT NULL COMMENT '北京时间批次冻结时间'
)
UNIQUE KEY(record_date, observer_source_id, observer_record_id, payload_hash)
COMMENT 'Observer 直写校验拒绝记录'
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
    observer_source_id CHAR(32) NOT NULL COMMENT 'PVC 中持久化的来源 ID',
    batch_id CHAR(64) NOT NULL COMMENT '确定性冻结批次 ID',
    first_record_id BIGINT NOT NULL COMMENT '批次第一条本地记录 ID',
    last_record_id BIGINT NOT NULL COMMENT '批次最后一条本地记录 ID',
    notification_count BIGINT NOT NULL COMMENT '已确认日期通知数',
    notification_digest CHAR(64) NOT NULL COMMENT '已确认日期通知集合摘要',
    confirmed_at DATETIME(3) NOT NULL COMMENT '批次冻结时间'
)
UNIQUE KEY(observer_source_id, batch_id)
COMMENT 'Observer 直写批次的持久完成凭据'
DISTRIBUTED BY HASH(observer_source_id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");
