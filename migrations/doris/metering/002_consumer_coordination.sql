-- 记录需要重算的日期、消费批次和分区恢复信息。汇总结果由后续脚本中的物化视图提供。

SET time_zone = 'Asia/Shanghai';

CREATE TABLE IF NOT EXISTS metering.summary_dirty_notifications (
    stat_date DATE NOT NULL COMMENT '日统计或重算通知对应的请求日期（北京时间）',
    notification_id CHAR(64) NOT NULL COMMENT '按版本、日期、原因、来源和证据计算的 SHA-256 摘要，用于去除重复的重算通知',
    reason VARCHAR(32) NOT NULL COMMENT '触发重算的原因码，取值为 INGEST、CONFLICT、INITIALIZE 或 REPAIR，不保存错误原文',
    source_id VARCHAR(512) NOT NULL COMMENT '通知来源 ID。INGEST 使用固定批次的 batch_id，其他原因使用各自的稳定标识',
    evidence_hash CHAR(64) NOT NULL COMMENT '对触发当天重算的事件或冲突证据集合计算的 SHA-256 摘要',
    kafka_topic VARCHAR(249) NULL COMMENT '事件或处理记录所属的 Kafka topic',
    kafka_partition INT NULL COMMENT 'Kafka 分区号。仅可比较同一 topic、同一分区内的 offset',
    first_offset BIGINT NULL COMMENT 'Kafka 分区区间的首个 offset，包含该位置',
    last_offset BIGINT NULL COMMENT 'Kafka 分区内本批次的最后一个 offset，包含该位置',
    created_at DATETIME(3) NOT NULL COMMENT '创建恢复记录或通知的时间（北京时间），不参与生成记录 ID'
)
UNIQUE KEY(stat_date, notification_id)
COMMENT '记录因事件入库、冲突或修复而需要重新汇总的日期'
DISTRIBUTED BY HASH(stat_date, notification_id) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS metering.consumer_batch_receipts (
    kafka_topic VARCHAR(249) NOT NULL COMMENT '事件或处理记录所属的 Kafka topic',
    kafka_partition INT NOT NULL COMMENT 'Kafka 分区号。仅可比较同一 topic、同一分区内的 offset',
    first_offset BIGINT NOT NULL COMMENT 'Kafka 分区区间的首个 offset，包含该位置',
    last_offset BIGINT NOT NULL COMMENT 'Kafka 分区内本批次的最后一个 offset，包含该位置',
    batch_id CHAR(64) NOT NULL COMMENT '对固定的 Kafka 位置范围及按 offset 排序的消息摘要、校验分类计算的 SHA-256 摘要',
    next_offset BIGINT NOT NULL COMMENT '本批最后一个 offset 加 1。批次凭据可能先于 Kafka 提交，不能据此判断已连续提交到哪里',
    notification_count BIGINT NOT NULL COMMENT '本批已登记且在 Doris 中可查的日期通知数，可以为 0',
    notification_digest CHAR(64) NOT NULL COMMENT '将本批已确认的通知按日期和通知 ID 排序后计算的 SHA-256 摘要',
    confirmed_at DATETIME(3) NOT NULL COMMENT '首次确定批次时记录的北京时间，重试沿用原值。写入确认和 Kafka 提交可能更晚'
)
UNIQUE KEY(kafka_topic, kafka_partition, first_offset, last_offset, batch_id)
COMMENT '记录已处理的消费批次，证明入库结果、冲突标记和日期通知均已可查'
DISTRIBUTED BY HASH(kafka_topic, kafka_partition) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS metering.consumer_partition_origins (
 group_id VARCHAR(128) NOT NULL COMMENT 'Kafka 消费组 ID。各组分别记录消费起点和缺口',
 kafka_topic VARCHAR(249) NOT NULL COMMENT '事件或处理记录所属的 Kafka topic',
 kafka_partition INT NOT NULL COMMENT 'Kafka 分区号。仅可比较同一 topic、同一分区内的 offset',
 origin_id CHAR(64) NOT NULL COMMENT '按消费组、topic、分区和可信起点等固定信息计算的 SHA-256 摘要',
 initial_offset BIGINT NOT NULL COMMENT '该消费组在此分区的可信起始 offset。新组取最早可用位置，已有组需显式接管',
 created_at DATETIME(3) NOT NULL COMMENT '创建恢复记录或通知的时间（北京时间），不参与生成记录 ID'
) UNIQUE KEY(group_id,kafka_topic,kafka_partition,origin_id)
COMMENT '记录每个消费分区的可信起点，用于检查消费是否连续以及恢复后是否完整'
DISTRIBUTED BY HASH(kafka_topic,kafka_partition) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write"="true");

CREATE TABLE IF NOT EXISTS metering.consumer_partition_gaps (
 group_id VARCHAR(128) NOT NULL COMMENT 'Kafka 消费组 ID。各组分别记录消费起点和缺口',
 kafka_topic VARCHAR(249) NOT NULL COMMENT '事件或处理记录所属的 Kafka topic',
 kafka_partition INT NOT NULL COMMENT 'Kafka 分区号。仅可比较同一 topic、同一分区内的 offset',
 gap_id CHAR(64) NOT NULL COMMENT '按消费组、分区和缺口信息计算的 SHA-256 摘要，避免重复记录同一缺口',
 first_offset BIGINT NOT NULL COMMENT 'Kafka 分区区间的首个 offset，包含该位置',
 next_offset BIGINT NOT NULL COMMENT '缺口结束后的第一个 offset。缺口包含 first_offset，不包含此位置',
 reason VARCHAR(64) NOT NULL COMMENT '消费缺口的原因码。恢复消费后仍保留缺口记录，历史区间仍需核验',
 detected_at DATETIME(3) NOT NULL COMMENT 'Consumer 发现冲突或消费缺口的时间（北京时间）'
) UNIQUE KEY(group_id,kafka_topic,kafka_partition,gap_id)
COMMENT '记录无法确认是否已完整消费的 offset 区间'
DISTRIBUTED BY HASH(kafka_topic,kafka_partition) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write"="true");
