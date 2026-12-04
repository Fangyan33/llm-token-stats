-- Current collection facts and diagnostic views for Apache Doris 4.1.3.

-- Fresh databases only; Beijing calendar retention is enforced by usage-worker.

-- Replica allocation follows the database policy; review fixed buckets for production.

SET time_zone = 'Asia/Shanghai';

CREATE DATABASE IF NOT EXISTS metering;

CREATE TABLE IF NOT EXISTS metering.events_raw (
    request_date DATE NOT NULL COMMENT '北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导',
    observation_id VARCHAR(36) NOT NULL COMMENT 'Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key',
    event_id VARCHAR(42) NOT NULL COMMENT '事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突',
    payload_hash CHAR(64) NOT NULL COMMENT '当前规范事件 JSON 的 SHA-256；与事件 ID 共同保留内容变体并实现幂等',
    schema_version INT NOT NULL COMMENT '唯一事件契约版本，当前为 1；未知版本由 Consumer 暂停对应分区',
    event_type VARCHAR(32) NOT NULL COMMENT '事件类型：request_started 或 usage_observed；两者合计仍是一次请求',
    x_request_id VARCHAR(128) NULL COMMENT '网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重',
    logical_request_id VARCHAR(128) NULL COMMENT 'Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重',
    user_id VARCHAR(512) NULL COMMENT '按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL',
    user_agent VARCHAR(2048) NULL COMMENT '标准 User-Agent 请求头快照；未知为 NULL',
    request_headers MAP<STRING, STRING> NOT NULL COMMENT '白名单请求头的小写名称与字符串值；无有效项为空 Map',
    observation_scope VARCHAR(32) NOT NULL COMMENT '观察范围，当前固定 gateway_response，不代表所有隐藏的上游尝试',
    producer_id VARCHAR(128) NOT NULL COMMENT '生成此事件的 Observer 实例标识，部署时使用实际 Pod UID',
    gateway_instance_id VARCHAR(128) NOT NULL COMMENT '观察请求的网关实例标识，新版为命名空间/Pod名称，历史值可能为Pod UID',
    config_version VARCHAR(128) NOT NULL COMMENT '请求开始时冻结的采集配置版本，需在 Observer 和 Consumer 登记',
    adapter_id VARCHAR(64) NOT NULL COMMENT '响应协议适配器，当前为 chat_completions_v1',
    route_name VARCHAR(128) NOT NULL COMMENT '实际 Envoy HTTP 路由名，不可读时为 unknown；仅诊断，不代表 VirtualService 或归属',
    request_host VARCHAR(253) NULL COMMENT '规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL',
    cluster_name VARCHAR(128) NOT NULL COMMENT 'Observer 配置固定的集群名称，业务请求不能覆盖',
    deployment_environment VARCHAR(16) NOT NULL COMMENT 'Observer 固定部署环境：prd、stg 或 dev',
    mapping_status VARCHAR(32) NOT NULL COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    mapping_version CHAR(64) NULL COMMENT '成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL',
    customer_mapping_status VARCHAR(32) NOT NULL COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    customer_mapping_version CHAR(64) NULL COMMENT '成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL',
    service_id VARCHAR(128) NULL COMMENT '服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值',
    service_name VARCHAR(512) NULL COMMENT '请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    provider_name VARCHAR(512) NULL COMMENT '请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    customer_name VARCHAR(512) NULL COMMENT '请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    api_key_id VARCHAR(128) NULL COMMENT '客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token',
    customer_id VARCHAR(128) NULL COMMENT '与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID',
    provider_id VARCHAR(128) NULL COMMENT '服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方',
    identity_status VARCHAR(16) NOT NULL COMMENT '客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定',
    identity_hash CHAR(64) NOT NULL COMMENT '固定十七项归属与部署及用户快照元组的规范 SHA-256，不含原始密钥或诊断路由',
    request_started_at_ms BIGINT NOT NULL COMMENT '网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期',
    response_streaming BOOLEAN NULL COMMENT '响应是否流式；未知为 NULL',
    first_output_elapsed_us BIGINT NULL COMMENT '首个有效生成内容相对请求头的微秒耗时；未知为 NULL',
    last_output_elapsed_us BIGINT NULL COMMENT '最后观测的有效生成内容相对请求头的微秒耗时；未知为 NULL',
    observation_ended_at_ms BIGINT NULL COMMENT 'Observer 结束观察的 Unix 毫秒时间；start 为 NULL，不等于业务结束时间',
    request_finished_at_ms BIGINT NULL COMMENT '有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL',
    event_created_at_ms BIGINT NOT NULL COMMENT 'Observer 创建此事件的 Unix 毫秒时间，不作为请求统计日期',
    request_model VARCHAR(1024) NULL COMMENT '请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL',
    request_body MAP<STRING, STRING> NULL COMMENT '请求开始事件按 Observer 选择器提取的请求正文字段，键为配置别名，值为截断后的文本；无有效项为 NULL',
    response_model VARCHAR(1024) NULL COMMENT '响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL',
    http_status SMALLINT NULL COMMENT '网关可见的 HTTP 响应状态码；未知或开始事件为 NULL',
    upstream_attempt_count INT NULL COMMENT '网关可靠取得的上游尝试次数；未知为 NULL，不据此推算隐藏消耗',
    response_flags STRING NULL COMMENT '白名单内的网关响应标志；未可靠取得或未登记时为 NULL',
    response_code_details STRING NULL COMMENT '白名单内的网关响应诊断码；不保存任意错误文本，未知为 NULL',
    business_outcome VARCHAR(32) NULL COMMENT '有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL',
    terminal_observed TINYINT NOT NULL COMMENT '是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL',
    observation_status VARCHAR(16) NULL COMMENT '观察完整度：complete、partial 或 unknown；start 为 NULL，不等于 HTTP 成功',
    usage_status VARCHAR(16) NOT NULL COMMENT '用量状态：响应为 known/partial/unknown/conflict；请求开启采集为 partial/unknown，关闭为 not_applicable',
    usage_eligible TINYINT NOT NULL COMMENT '这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费',
    input_tokens BIGINT NULL COMMENT '输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    input_tokens_source VARCHAR(16) NULL COMMENT '输入 token 来源：响应为 reported/unknown；请求为 estimated/unknown，关闭请求体采集时为 NULL',
    output_tokens BIGINT NULL COMMENT '输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    output_tokens_source VARCHAR(16) NULL COMMENT '输出 token 总量的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    cached_read_tokens BIGINT NULL COMMENT '输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    cached_read_tokens_source VARCHAR(16) NULL COMMENT '输入中的缓存读取 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    cached_write_tokens BIGINT NULL COMMENT '输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    cached_write_tokens_source VARCHAR(16) NULL COMMENT '输入中的缓存写入 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    reasoning_tokens BIGINT NULL COMMENT '输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    reasoning_tokens_source VARCHAR(16) NULL COMMENT '输出中的推理 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    reported_total_tokens BIGINT NULL COMMENT '服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    reported_total_tokens_source VARCHAR(16) NULL COMMENT '服务单独上报的总 token 数的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    raw_usage_json STRING NOT NULL COMMENT '仅含白名单数字用量字段的规范 JSON，不含正文或密钥；最多 4096 字节',
    raw_usage_truncated TINYINT NOT NULL COMMENT '原始用量 JSON 是否因界限截断：1 是、0 否',
    anomaly_codes ARRAY<VARCHAR(64)> NOT NULL COMMENT '固定、排序且去重的异常码数组；不包含任意错误文本',
    event_json STRING NOT NULL COMMENT '通过契约校验的规范事件 JSON，用于重放和冲突核验，包含配置选中的请求正文字段',
    kafka_topic VARCHAR(249) NULL COMMENT 'Kafka topic，仅 Kafka 投递填写',
    kafka_partition INT NULL COMMENT 'Kafka 分区，仅 Kafka 投递填写',
    kafka_offset BIGINT NULL COMMENT 'Kafka offset，仅 Kafka 投递填写',
    ingested_at DATETIME(3) NOT NULL COMMENT 'Consumer 冻结批次的入库审计时间，北京时间，不作为请求统计日期',
    observer_source_id CHAR(32) NULL COMMENT 'Observer 持久卷来源 ID',
    observer_record_id BIGINT NULL COMMENT '来源卷内 SQLite 记录 ID'
)
UNIQUE KEY(request_date, observation_id, event_id, payload_hash)
COMMENT '规范计量事件事实表；保留同事件不同内容的变体，支撑明细、重放与冲突核验'
PARTITION BY RANGE(request_date) ()
DISTRIBUTED BY HASH(observation_id) BUCKETS 16
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-2147483648",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.create_history_partition" = "false",
    "dynamic_partition.time_zone" = "Asia/Shanghai"
);

CREATE TABLE IF NOT EXISTS metering.request_conflict_ids (
    observation_id VARCHAR(36) NOT NULL COMMENT 'Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key',
    detected_at DATETIME(3) NOT NULL COMMENT 'Consumer 发现冲突或消费缺口的 北京时间 时间'
)
UNIQUE KEY(observation_id)
COMMENT '请求级持久冲突标记表；证据过期后仍阻止冲突请求重新进入有效统计'
DISTRIBUTED BY HASH(observation_id) BUCKETS 16
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS metering.ingest_rejections (
    kafka_record_date DATE NOT NULL COMMENT 'Kafka 消息时间戳对应的 北京时间 日期，用于拒收诊断分区及保留',
    kafka_topic VARCHAR(249) NOT NULL COMMENT '事件或处理证据所属的 Kafka topic 名称',
    kafka_partition INT NOT NULL COMMENT 'Kafka 分区编号，offset 只在同一 topic 和分区内比较',
    kafka_offset BIGINT NOT NULL COMMENT '消息在 Kafka 分区内的 offset，0 是有效位置',
    payload_hash CHAR(64) NOT NULL COMMENT '被拒收的原始 Kafka value 字节的 SHA-256，仅保存摘要而不保存原始消息',
    reason VARCHAR(64) NOT NULL COMMENT '固定原因码，不包含原始消息、密钥或任意错误文本',
    kafka_record_at DATETIME(3) NOT NULL COMMENT 'Kafka 消息时间戳对应的 北京时间 时间，不替代请求开始时间',
    ingested_at DATETIME(3) NOT NULL COMMENT 'Consumer 冻结批次的入库审计时间，北京时间，不作为请求统计日期'
)
UNIQUE KEY(kafka_record_date, kafka_topic, kafka_partition, kafka_offset, payload_hash)
COMMENT 'Kafka 消息拒收诊断表；仅保存来源坐标、摘要及固定原因，不保存原始消息'
PARTITION BY RANGE(kafka_record_date) ()
DISTRIBUTED BY HASH(kafka_topic, kafka_partition) BUCKETS 8
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-2147483648",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.create_history_partition" = "false",
    "dynamic_partition.time_zone" = "Asia/Shanghai"
);

-- 事件内容冲突诊断视图：从原始事件跨全部在线日期分区按观察请求和事件 ID 聚合，
-- 列出存在多个内容变体的事件及其摘要，供明细过滤和运维排查使用。
CREATE VIEW IF NOT EXISTS metering.event_conflicts (
    observation_id COMMENT 'Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key',
    event_id COMMENT '事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突',
    variant_count COMMENT '同一观察和事件 ID 在在线日期分区中的内容变体行数，大于 1 才进入此视图',
    payload_hashes COMMENT '同一事件的内容变体摘要集合，用于排查冲突，不含原始消息'
) AS
SELECT observation_id, event_id, COUNT(*) AS variant_count,
       ARRAY_AGG(payload_hash) AS payload_hashes
FROM metering.events_raw
GROUP BY observation_id, event_id
HAVING COUNT(*) > 1;

-- 事件业务明细视图：直接读取原始事件，排除同一事件 ID 的内容冲突并保留请求时的归属和名称快照。
-- 此处仅过滤事件级内容冲突；请求级时间、归属等冲突还需结合 requests.has_conflict 判断。
CREATE VIEW IF NOT EXISTS metering.event_details (
    request_date COMMENT '北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导',
    observation_id COMMENT 'Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key',
    event_id COMMENT '事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突',
    payload_hash COMMENT '当前规范事件 JSON 的 SHA-256；与事件 ID 共同保留内容变体并实现幂等',
    schema_version COMMENT '唯一事件契约版本，当前为 1；未知版本由 Consumer 暂停对应分区',
    event_type COMMENT '事件类型：request_started 或 usage_observed；两者合计仍是一次请求',
    x_request_id COMMENT '网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重',
    logical_request_id COMMENT 'Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重',
    user_id COMMENT '按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL',
    user_agent COMMENT '标准 User-Agent 请求头快照；未知为 NULL',
    request_headers COMMENT '白名单请求头的小写名称与字符串值；无有效项为空 Map',
    observation_scope COMMENT '观察范围，当前固定 gateway_response，不代表所有隐藏的上游尝试',
    producer_id COMMENT '生成此事件的 Observer 实例标识，部署时使用实际 Pod UID',
    gateway_instance_id COMMENT '观察请求的网关实例标识，新版为命名空间/Pod名称，历史值可能为Pod UID',
    config_version COMMENT '请求开始时冻结的采集配置版本，需在 Observer 和 Consumer 登记',
    adapter_id COMMENT '响应协议适配器，当前为 chat_completions_v1',
    route_name COMMENT '实际 Envoy HTTP 路由名，不可读时为 unknown；仅诊断，不代表 VirtualService 或归属',
    request_host COMMENT '规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL',
    cluster_name COMMENT 'Observer 配置固定的集群名称，业务请求不能覆盖',
    deployment_environment COMMENT 'Observer 固定部署环境：prd、stg 或 dev',
    mapping_status COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    mapping_version COMMENT '成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL',
    customer_mapping_status COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    customer_mapping_version COMMENT '成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL',
    service_id COMMENT '服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值',
    service_name COMMENT '请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    provider_name COMMENT '请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    customer_name COMMENT '请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    api_key_id COMMENT '客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token',
    customer_id COMMENT '与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID',
    provider_id COMMENT '服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方',
    identity_status COMMENT '客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定',
    request_started_at_ms COMMENT '网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期',
    response_streaming COMMENT '响应是否流式；未知为 NULL',
    first_output_elapsed_us COMMENT '首个有效生成内容相对请求头的微秒耗时；未知为 NULL',
    last_output_elapsed_us COMMENT '最后观测的有效生成内容相对请求头的微秒耗时；未知为 NULL',
    observation_ended_at_ms COMMENT 'Observer 结束观察的 Unix 毫秒时间；start 为 NULL，不等于业务结束时间',
    request_finished_at_ms COMMENT '有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL',
    event_created_at_ms COMMENT 'Observer 创建此事件的 Unix 毫秒时间，不作为请求统计日期',
    request_model COMMENT '请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL',
    request_body COMMENT '请求开始事件按 Observer 选择器提取的请求正文字段，键为配置别名，值为截断后的文本；无有效项为 NULL',
    response_model COMMENT '响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL',
    http_status COMMENT '网关可见的 HTTP 响应状态码；未知或开始事件为 NULL',
    upstream_attempt_count COMMENT '网关可靠取得的上游尝试次数；未知为 NULL，不据此推算隐藏消耗',
    response_flags COMMENT '白名单内的网关响应标志；未可靠取得或未登记时为 NULL',
    response_code_details COMMENT '白名单内的网关响应诊断码；不保存任意错误文本，未知为 NULL',
    business_outcome COMMENT '有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL',
    terminal_observed COMMENT '是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL',
    observation_status COMMENT '观察完整度：complete、partial 或 unknown；start 为 NULL，不等于 HTTP 成功',
    usage_status COMMENT '用量状态：响应为 known/partial/unknown/conflict；请求开启采集为 partial/unknown，关闭为 not_applicable',
    usage_eligible COMMENT '这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费',
    input_tokens COMMENT '输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    input_tokens_source COMMENT '输入 token 来源：响应为 reported/unknown；请求为 estimated/unknown，关闭请求体采集时为 NULL',
    output_tokens COMMENT '输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    output_tokens_source COMMENT '输出 token 总量的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    cached_read_tokens COMMENT '输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    cached_read_tokens_source COMMENT '输入中的缓存读取 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    cached_write_tokens COMMENT '输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    cached_write_tokens_source COMMENT '输入中的缓存写入 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    reasoning_tokens COMMENT '输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    reasoning_tokens_source COMMENT '输出中的推理 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    reported_total_tokens COMMENT '服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    reported_total_tokens_source COMMENT '服务单独上报的总 token 数的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    ttft_ms COMMENT '首有效输出延迟，毫秒；不可测为 NULL',
    tpot_ms COMMENT '请求整体每输出 token 耗时，毫秒；不可测为 NULL',
    raw_usage_json COMMENT '仅含白名单数字用量字段的规范 JSON，不含正文或密钥；最多 4096 字节',
    raw_usage_truncated COMMENT '原始用量 JSON 是否因界限截断：1 是、0 否',
    anomaly_codes COMMENT '固定、排序且去重的异常码数组；不包含任意错误文本'
) AS
SELECT v.request_date, v.observation_id, v.event_id, v.payload_hash,
       v.schema_version, v.event_type, v.x_request_id, v.logical_request_id, v.user_id, v.user_agent, v.request_headers,
       v.observation_scope, v.producer_id, v.gateway_instance_id, v.config_version,
       v.adapter_id, v.route_name, v.request_host, v.cluster_name,
       v.deployment_environment, v.mapping_status, v.mapping_version, v.customer_mapping_status,
       v.customer_mapping_version, v.service_id, v.service_name, v.provider_name,
       v.customer_name, v.api_key_id, v.customer_id, v.provider_id,
       v.identity_status, v.request_started_at_ms, v.response_streaming, v.first_output_elapsed_us, v.last_output_elapsed_us, v.observation_ended_at_ms, v.request_finished_at_ms,
       v.event_created_at_ms, v.request_model, v.request_body, v.response_model, v.http_status,
       v.upstream_attempt_count, v.response_flags, v.response_code_details, v.business_outcome,
       v.terminal_observed, v.observation_status, v.usage_status, v.usage_eligible,
       v.input_tokens, v.input_tokens_source, v.output_tokens, v.output_tokens_source,
       v.cached_read_tokens, v.cached_read_tokens_source, v.cached_write_tokens, v.cached_write_tokens_source,
       v.reasoning_tokens, v.reasoning_tokens_source, v.reported_total_tokens, v.reported_total_tokens_source,
       CASE WHEN v.response_streaming = 1 AND v.first_output_elapsed_us >= 0 THEN CAST(v.first_output_elapsed_us AS DOUBLE) / 1000.0 END AS ttft_ms,
       CASE WHEN v.response_streaming = 1 AND v.first_output_elapsed_us >= 0 AND v.last_output_elapsed_us >= v.first_output_elapsed_us AND v.terminal_observed = 1 AND v.observation_status = 'complete' AND v.usage_status <> 'conflict' AND v.output_tokens_source = 'reported' AND v.output_tokens > 1 THEN CAST(v.last_output_elapsed_us - v.first_output_elapsed_us AS DOUBLE) / 1000.0 / NULLIF(v.output_tokens - 1, 0) END AS tpot_ms,
       v.raw_usage_json, v.raw_usage_truncated, v.anomaly_codes
FROM metering.events_raw v
LEFT JOIN metering.event_conflicts c
  ON v.observation_id = c.observation_id AND v.event_id = c.event_id
WHERE c.event_id IS NULL;

-- 请求诊断视图：跨全部在线日期合并同一观察的开始与结果事件，一个请求一行。
-- 检查事件变体、开始时间、日期、身份及名称快照和持久冲突标记；冲突请求保留并以 has_conflict 标识。
CREATE VIEW IF NOT EXISTS metering.requests (
    request_date COMMENT '北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导',
    observation_id COMMENT 'Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key',
    logical_request_id COMMENT 'Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重',
    user_id COMMENT '按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL',
    user_agent COMMENT '标准 User-Agent 请求头快照；未知为 NULL',
    request_headers COMMENT '白名单请求头的小写名称与字符串值；无有效项为空 Map',
    start_variants COMMENT '该观察的开始事件内容变体数；大于 1 表示冲突，不是调用次数',
    usage_variants COMMENT '该观察的结果事件内容变体数；0 表示未观察结果，大于 1 表示冲突',
    request_started_at_ms COMMENT '网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期',
    x_request_id COMMENT '网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重',
    customer_id COMMENT '与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID',
    service_id COMMENT '服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值',
    service_name COMMENT '请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    provider_name COMMENT '请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    customer_name COMMENT '请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    provider_id COMMENT '服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方',
    cluster_name COMMENT 'Observer 配置固定的集群名称，业务请求不能覆盖',
    deployment_environment COMMENT 'Observer 固定部署环境：prd、stg 或 dev',
    request_host COMMENT '规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL',
    mapping_status COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    mapping_version COMMENT '成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL',
    customer_mapping_status COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    customer_mapping_version COMMENT '成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL',
    response_model COMMENT '响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL',
    usage_status COMMENT '唯一结果事件的用量状态；无结果为 not_observed，多结果变体为 conflict',
    observation_status COMMENT '唯一结果事件的观察完整度；无结果为 not_observed，多结果变体为 conflict',
    input_tokens COMMENT '输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    output_tokens COMMENT '输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    request_finished_at_ms COMMENT '有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL',
    terminal_observed COMMENT '是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL',
    business_outcome COMMENT '有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL',
    ttft_ms COMMENT '无请求冲突时的首输出延迟，毫秒',
    tpot_ms COMMENT '无请求冲突时的每输出 token 耗时，毫秒',
    has_conflict COMMENT '请求是否有内容、时间、日期、归属或持久冲突标记：1 是、0 否；为 1 时禁止用于有效统计'
) AS
SELECT a.request_date, a.observation_id, a.logical_request_id, a.user_id, a.user_agent, a.request_headers, a.start_variants, a.usage_variants,
       a.request_started_at_ms, a.x_request_id, a.customer_id, a.service_id, a.service_name, a.provider_name, a.customer_name, a.provider_id, a.cluster_name, a.deployment_environment, a.request_host, a.mapping_status, a.mapping_version, a.customer_mapping_status, a.customer_mapping_version,
       CASE WHEN a.usage_variants = 1 THEN a.response_model END AS response_model,
       CASE WHEN a.usage_variants = 0 THEN 'not_observed'
            WHEN a.usage_variants = 1 THEN a.usage_status ELSE 'conflict' END AS usage_status,
       CASE WHEN a.usage_variants = 0 THEN 'not_observed'
            WHEN a.usage_variants = 1 THEN a.observation_status ELSE 'conflict' END AS observation_status,
       CASE WHEN a.usage_variants = 1 THEN a.input_tokens END AS input_tokens,
       CASE WHEN a.usage_variants = 1 THEN a.output_tokens END AS output_tokens,
       CASE WHEN a.usage_variants = 1 THEN a.request_finished_at_ms END AS request_finished_at_ms,
       CASE WHEN a.usage_variants = 1 THEN a.terminal_observed ELSE 0 END AS terminal_observed,
       CASE WHEN a.usage_variants = 1 THEN a.business_outcome END AS business_outcome,
       CASE WHEN a.start_variants <= 1 AND a.usage_variants = 1 AND a.started_count = 1 AND a.date_count = 1 AND a.identity_count = 1 AND a.name_count = 1 AND m.observation_id IS NULL THEN d.ttft_ms END AS ttft_ms,
       CASE WHEN a.start_variants <= 1 AND a.usage_variants = 1 AND a.started_count = 1 AND a.date_count = 1 AND a.identity_count = 1 AND a.name_count = 1 AND m.observation_id IS NULL THEN d.tpot_ms END AS tpot_ms,
       CASE WHEN a.start_variants > 1 OR a.usage_variants > 1
                 OR a.started_count > 1 OR a.date_count > 1 OR a.identity_count > 1 OR a.name_count > 1
                 OR m.observation_id IS NOT NULL THEN 1 ELSE 0 END AS has_conflict
FROM (
    SELECT observation_id, MAX(logical_request_id) AS logical_request_id, MAX(user_id) AS user_id, ANY_VALUE(user_agent) AS user_agent, ANY_VALUE(request_headers) AS request_headers, MIN(request_date) AS request_date,
           SUM(CASE WHEN event_type = 'request_started' THEN 1 ELSE 0 END) AS start_variants,
           SUM(CASE WHEN event_type = 'usage_observed' THEN 1 ELSE 0 END) AS usage_variants,
           COUNT(DISTINCT request_started_at_ms) AS started_count,
           COUNT(DISTINCT request_date) AS date_count,
           COUNT(DISTINCT CAST(JSON_ARRAY(service_id, provider_id, api_key_id, customer_id, identity_status, config_version, gateway_instance_id, adapter_id, x_request_id, logical_request_id, cluster_name, deployment_environment, mapping_status, mapping_version, customer_mapping_status, customer_mapping_version, user_id) AS STRING)) AS identity_count,
           COUNT(DISTINCT CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) AS name_count,
           MIN(request_started_at_ms) AS request_started_at_ms,
           MAX(x_request_id) AS x_request_id,
           MAX(customer_id) AS customer_id,
           MAX(provider_id) AS provider_id,
           MAX(service_id) AS service_id,
           CASE WHEN COUNT(DISTINCT CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) = 1 THEN MAX(service_name) END AS service_name,
           CASE WHEN COUNT(DISTINCT CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) = 1 THEN MAX(provider_name) END AS provider_name,
           CASE WHEN COUNT(DISTINCT CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) = 1 THEN MAX(customer_name) END AS customer_name,
           MAX(cluster_name) AS cluster_name, MAX(deployment_environment) AS deployment_environment, MAX(request_host) AS request_host, MAX(mapping_status) AS mapping_status, MAX(mapping_version) AS mapping_version, MAX(customer_mapping_status) AS customer_mapping_status, MAX(customer_mapping_version) AS customer_mapping_version,
           MAX(CASE WHEN event_type = 'usage_observed' THEN response_model END) AS response_model,
           MAX(CASE WHEN event_type = 'usage_observed' THEN usage_status END) AS usage_status,
           MAX(CASE WHEN event_type = 'usage_observed' THEN observation_status END) AS observation_status,
           MAX(CASE WHEN event_type = 'usage_observed' THEN input_tokens END) AS input_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN output_tokens END) AS output_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN request_finished_at_ms END) AS request_finished_at_ms,
           MAX(CASE WHEN event_type = 'usage_observed' THEN terminal_observed END) AS terminal_observed,
           MAX(CASE WHEN event_type = 'usage_observed' THEN business_outcome END) AS business_outcome
    FROM metering.events_raw
    GROUP BY observation_id
) a
LEFT JOIN metering.request_conflict_ids m ON a.observation_id = m.observation_id
LEFT JOIN metering.event_details d ON a.observation_id = d.observation_id AND d.event_type = 'usage_observed';

-- 有效用量明细视图直接读取输入、输出 token 均已知的响应事件，并排除已有持久冲突标记的观察。
CREATE VIEW IF NOT EXISTS metering.usage_effective (
    request_date COMMENT '北京时间 请求日期，由 request_started_at_ms 换算，不由事件到达时间或 UUID 推导',
    observation_id COMMENT 'Observer 为一次观察生成的规范 UUIDv4；内部主标识及 Kafka key',
    event_id COMMENT '事件标识，观察 ID 加 :start 或 :usage；同 ID 不同内容属于冲突',
    payload_hash COMMENT '当前规范事件 JSON 的 SHA-256；与事件 ID 共同保留内容变体并实现幂等',
    schema_version COMMENT '唯一事件契约版本，当前为 1；未知版本由 Consumer 暂停对应分区',
    event_type COMMENT '事件类型：request_started 或 usage_observed；两者合计仍是一次请求',
    x_request_id COMMENT '网关可见的 X-Request-Id，仅辅助关联；可空、可重复，不用于授权或去重',
    logical_request_id COMMENT 'Wasm 按配置提取的客户端请求 ID；可空、可重复，不用于内部去重',
    user_id COMMENT '按有序候选头提取的用户 ID；客户端上报的统计维度，未知为 NULL',
    user_agent COMMENT '标准 User-Agent 请求头快照；未知为 NULL',
    request_headers COMMENT '白名单请求头的小写名称与字符串值；无有效项为空 Map',
    observation_scope COMMENT '观察范围，当前固定 gateway_response，不代表所有隐藏的上游尝试',
    producer_id COMMENT '生成此事件的 Observer 实例标识，部署时使用实际 Pod UID',
    gateway_instance_id COMMENT '观察请求的网关实例标识，新版为命名空间/Pod名称，历史值可能为Pod UID',
    config_version COMMENT '请求开始时冻结的采集配置版本，需在 Observer 和 Consumer 登记',
    adapter_id COMMENT '响应协议适配器，当前为 chat_completions_v1',
    route_name COMMENT '实际 Envoy HTTP 路由名，不可读时为 unknown；仅诊断，不代表 VirtualService 或归属',
    request_host COMMENT '规范入口 DNS 域名；转小写并去端口及末尾根点，非法输入为 NULL',
    cluster_name COMMENT 'Observer 配置固定的集群名称，业务请求不能覆盖',
    deployment_environment COMMENT 'Observer 固定部署环境：prd、stg 或 dev',
    mapping_status COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    mapping_version COMMENT '成功服务解析快照的规范 SHA-256，绑定 Host、集群、环境及服务和供应商；未知为 NULL',
    customer_mapping_status COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited；空 URI 为未实现占位，配置 HTTP/HTTPS 可解析',
    customer_mapping_version COMMENT '成功客户解析快照的规范 SHA-256，绑定部署上下文、API Key ID 和客户；未知为 NULL',
    service_id COMMENT '服务接口返回的服务 ID；未实现或失败为 NULL，不使用默认服务补值',
    service_name COMMENT '请求发生时的服务名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    provider_name COMMENT '请求发生时的供应商名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    customer_name COMMENT '请求发生时的客户名称快照；解析未知时为 NULL，不用最新名称覆盖历史',
    api_key_id COMMENT '客户接口返回的稳定 API Key ID；未知为 NULL，绝不是原始 Bearer token',
    customer_id COMMENT '与 api_key_id 同次成功解析得到的客户 ID；未知为 NULL，不采信客户端自报 ID',
    provider_id COMMENT '服务接口返回的服务所属供应商 ID；未知为 NULL，不代表隐藏的实际执行方',
    identity_status COMMENT '客户归属状态：known 或 invalid；仅完整客户解析成功为 known，不表示鉴权判定',
    request_started_at_ms COMMENT '网关观察到请求头的 Unix 毫秒时间；决定 北京时间 统计日期',
    response_streaming COMMENT '响应是否流式；未知为 NULL',
    first_output_elapsed_us COMMENT '首个有效生成内容相对请求头的微秒耗时；未知为 NULL',
    last_output_elapsed_us COMMENT '最后观测的有效生成内容相对请求头的微秒耗时；未知为 NULL',
    observation_ended_at_ms COMMENT 'Observer 结束观察的 Unix 毫秒时间；start 为 NULL，不等于业务结束时间',
    request_finished_at_ms COMMENT '有效网关 End 提供的请求结束 Unix 毫秒时间；未收到有效 End 时为 NULL',
    event_created_at_ms COMMENT 'Observer 创建此事件的 Unix 毫秒时间，不作为请求统计日期',
    request_model COMMENT '请求正文中可靠提取的模型名或 ID；未取得或非法时为 NULL',
    response_model COMMENT '响应上报的模型名或 ID，可能不同于请求模型；未取得或非法时为 NULL',
    http_status COMMENT '网关可见的 HTTP 响应状态码；未知或开始事件为 NULL',
    upstream_attempt_count COMMENT '网关可靠取得的上游尝试次数；未知为 NULL，不据此推算隐藏消耗',
    response_flags COMMENT '白名单内的网关响应标志；未可靠取得或未登记时为 NULL',
    response_code_details COMMENT '白名单内的网关响应诊断码；不保存任意错误文本，未知为 NULL',
    business_outcome COMMENT '有没有观察到响应完整结束？response_complete、stream_incomplete 或 unknown；start 为 NULL',
    terminal_observed COMMENT '是否收到有效网关 End：1 是、0 否；为 0 时请求结束时间必须为 NULL',
    observation_status COMMENT '观察完整度：complete、partial 或 unknown；start 为 NULL，不等于 HTTP 成功',
    usage_status COMMENT '用量状态：响应为 known/partial/unknown/conflict；请求开启采集为 partial/unknown，关闭为 not_applicable',
    usage_eligible COMMENT '这条用量是否符合有效统计条件，可以作为统计候选？1 是、0 否；不表示可收费',
    input_tokens COMMENT '输入 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    input_tokens_source COMMENT '输入 token 来源：响应为 reported/unknown；请求为 estimated/unknown，关闭请求体采集时为 NULL',
    output_tokens COMMENT '输出 token 总量；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    output_tokens_source COMMENT '输出 token 总量的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    cached_read_tokens COMMENT '输入中的缓存读取 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    cached_read_tokens_source COMMENT '输入中的缓存读取 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    cached_write_tokens COMMENT '输入中的缓存写入 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    cached_write_tokens_source COMMENT '输入中的缓存写入 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    reasoning_tokens COMMENT '输出中的推理 token 子项；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    reasoning_tokens_source COMMENT '输出中的推理 token 子项的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    reported_total_tokens COMMENT '服务单独上报的总 token 数；NULL 表示未知，0 表示服务报告的有效零值；子项不与父项重复相加',
    reported_total_tokens_source COMMENT '服务单独上报的总 token 数的来源：响应为 reported/unknown；请求仅 unknown，关闭请求体采集时为 NULL',
    ttft_ms COMMENT '首有效输出延迟，毫秒；不可测为 NULL',
    tpot_ms COMMENT '请求整体每输出 token 耗时，毫秒；不可测为 NULL',
    raw_usage_json COMMENT '仅含白名单数字用量字段的规范 JSON，不含正文或密钥；最多 4096 字节',
    raw_usage_truncated COMMENT '原始用量 JSON 是否因界限截断：1 是、0 否',
    anomaly_codes COMMENT '固定、排序且去重的异常码数组；不包含任意错误文本'
) AS
SELECT v.request_date, v.observation_id, v.event_id, v.payload_hash,
       v.schema_version, v.event_type, v.x_request_id, v.logical_request_id, v.user_id, v.user_agent, v.request_headers,
       v.observation_scope, v.producer_id, v.gateway_instance_id, v.config_version,
       v.adapter_id, v.route_name, v.request_host, v.cluster_name,
       v.deployment_environment, v.mapping_status, v.mapping_version, v.customer_mapping_status,
       v.customer_mapping_version, v.service_id, v.service_name, v.provider_name,
       v.customer_name, v.api_key_id, v.customer_id, v.provider_id,
       v.identity_status, v.request_started_at_ms, v.response_streaming, v.first_output_elapsed_us, v.last_output_elapsed_us, v.observation_ended_at_ms, v.request_finished_at_ms,
       v.event_created_at_ms, v.request_model, v.response_model, v.http_status,
       v.upstream_attempt_count, v.response_flags, v.response_code_details, v.business_outcome,
       v.terminal_observed, v.observation_status, v.usage_status, v.usage_eligible,
       v.input_tokens, v.input_tokens_source, v.output_tokens, v.output_tokens_source,
       v.cached_read_tokens, v.cached_read_tokens_source, v.cached_write_tokens, v.cached_write_tokens_source,
       v.reasoning_tokens, v.reasoning_tokens_source, v.reported_total_tokens, v.reported_total_tokens_source,
       CASE WHEN v.response_streaming = 1 AND v.first_output_elapsed_us >= 0 THEN CAST(v.first_output_elapsed_us AS DOUBLE) / 1000.0 END AS ttft_ms,
       CASE WHEN v.response_streaming = 1 AND v.first_output_elapsed_us >= 0 AND v.last_output_elapsed_us >= v.first_output_elapsed_us AND v.terminal_observed = 1 AND v.observation_status = 'complete' AND v.usage_status <> 'conflict' AND v.output_tokens_source = 'reported' AND v.output_tokens > 1 THEN CAST(v.last_output_elapsed_us - v.first_output_elapsed_us AS DOUBLE) / 1000.0 / NULLIF(v.output_tokens - 1, 0) END AS tpot_ms,
       v.raw_usage_json, v.raw_usage_truncated, v.anomaly_codes
FROM metering.events_raw v
LEFT ANTI JOIN metering.request_conflict_ids m ON v.observation_id = m.observation_id
WHERE v.event_type = 'usage_observed'
  AND v.input_tokens IS NOT NULL AND v.output_tokens IS NOT NULL;
