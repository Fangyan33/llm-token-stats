-- 在 Apache Doris 4.1.3 中创建计量事件表和诊断视图。

-- 仅用于新库。usage-worker 按北京时间计算数据保留期限。

-- 副本分配沿用数据库策略。上线前请核对固定分桶数是否适合生产负载。

SET time_zone = 'Asia/Shanghai';

CREATE DATABASE IF NOT EXISTS metering;

CREATE TABLE IF NOT EXISTS metering.events_raw (
    request_date DATE NOT NULL COMMENT '请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID',
    observation_id VARCHAR(36) NOT NULL COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    event_id VARCHAR(42) NOT NULL COMMENT '事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突',
    payload_hash CHAR(64) NOT NULL COMMENT '规范化事件 JSON 的 SHA-256 摘要。相同事件重复写入时去重，内容不同时保留各版本',
    schema_version INT NOT NULL COMMENT '事件格式版本，当前为 1。Consumer 遇到未知版本时暂停消费相应分区',
    event_type VARCHAR(32) NOT NULL COMMENT 'request_started 表示请求开始，usage_observed 表示观察结果。两者合计一次请求',
    x_request_id VARCHAR(128) NULL COMMENT '网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重',
    logical_request_id VARCHAR(128) NULL COMMENT 'Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重',
    user_id VARCHAR(512) NULL COMMENT '客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL',
    user_agent VARCHAR(2048) NULL COMMENT '请求到达时的 User-Agent，未知时为 NULL',
    request_headers MAP<STRING, STRING> NOT NULL COMMENT '白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map',
    observation_scope VARCHAR(32) NOT NULL COMMENT '观察范围固定为 gateway_response，只记录网关可见的响应，无法覆盖所有上游重试',
    producer_id VARCHAR(128) NOT NULL COMMENT '生成事件的 Observer 实例 ID，部署时取 Pod UID',
    gateway_instance_id VARCHAR(128) NOT NULL COMMENT '接收请求的网关实例。格式为命名空间/Pod 名称，旧记录可能使用 Pod UID',
    config_version VARCHAR(128) NOT NULL COMMENT '请求开始时生效的采集配置版本。Observer 和 Consumer 均需登记此版本',
    adapter_id VARCHAR(64) NOT NULL COMMENT '解析响应所用的协议适配器，当前为 chat_completions_v1',
    route_name VARCHAR(128) NOT NULL COMMENT 'Envoy 实际匹配的 HTTP 路由名，读取失败时为 unknown。仅用于诊断，不能据此判断 VirtualService 或归属',
    request_host VARCHAR(253) NULL COMMENT '入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL',
    cluster_name VARCHAR(128) NOT NULL COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment VARCHAR(16) NOT NULL COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    mapping_status VARCHAR(32) NOT NULL COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    mapping_version CHAR(64) NULL COMMENT '服务查询成功后，按 Host、集群、环境、服务和供应商信息计算的 SHA-256 摘要。未知时为 NULL',
    customer_mapping_status VARCHAR(32) NOT NULL COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    customer_mapping_version CHAR(64) NULL COMMENT '客户查询成功后，按部署环境信息、API Key ID 和客户信息计算的 SHA-256 摘要。未知时为 NULL',
    service_id VARCHAR(128) NULL COMMENT '服务接口返回的服务 ID。未配置查询或查询失败时为 NULL，不填默认值',
    service_name VARCHAR(512) NULL COMMENT '请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录',
    provider_name VARCHAR(512) NULL COMMENT '请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录',
    customer_name VARCHAR(512) NULL COMMENT '请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录',
    api_key_id VARCHAR(128) NULL COMMENT '客户接口返回的稳定 API Key ID，未知时为 NULL。此字段不保存原始 Bearer token',
    customer_id VARCHAR(128) NULL COMMENT '与 api_key_id 在同一次查询中返回的客户 ID，未知时为 NULL。忽略客户端自报的 ID',
    provider_id VARCHAR(128) NULL COMMENT '服务接口返回的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游',
    identity_status VARCHAR(16) NOT NULL COMMENT '客户信息完整且查询成功时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果',
    identity_hash CHAR(64) NOT NULL COMMENT '对归属、部署和用户信息等 17 项固定字段做规范化后计算的 SHA-256 摘要。计算时排除原始密钥和诊断路由',
    request_started_at_ms BIGINT NOT NULL COMMENT '网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期',
    response_streaming BOOLEAN NULL COMMENT '是否为流式响应，未知时为 NULL',
    first_output_elapsed_us BIGINT NULL COMMENT '从网关收到请求头到首次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL',
    last_output_elapsed_us BIGINT NULL COMMENT '从网关收到请求头到最后一次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL',
    observation_ended_at_ms BIGINT NULL COMMENT 'Observer 停止观察的 Unix 毫秒时间戳，可能与业务结束时间不同。开始事件中为 NULL',
    request_finished_at_ms BIGINT NULL COMMENT '网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL',
    event_created_at_ms BIGINT NOT NULL COMMENT 'Observer 创建事件的 Unix 毫秒时间戳，不用于确定请求的统计日期',
    request_model VARCHAR(1024) NULL COMMENT '从请求正文提取的模型名或 ID，缺失或无效时为 NULL',
    request_body MAP<STRING, STRING> NULL COMMENT 'Observer 按配置从请求正文提取的字段，仅用于开始事件。键为配置别名，值为按长度限制截取的文本，无有效字段时为 NULL',
    response_model VARCHAR(1024) NULL COMMENT '服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL',
    http_status SMALLINT NULL COMMENT '网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL',
    upstream_attempt_count INT NULL COMMENT '网关确认的上游尝试次数，未知时为 NULL。不能据此推算重试消耗的 token',
    response_flags STRING NULL COMMENT '网关响应标志。无法确认或未列入白名单时为 NULL',
    response_code_details STRING NULL COMMENT '白名单内的网关响应诊断码，未知时为 NULL。此字段不保存错误原文',
    business_outcome VARCHAR(32) NULL COMMENT '响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL',
    terminal_observed TINYINT NOT NULL COMMENT '收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL',
    observation_status VARCHAR(16) NULL COMMENT '观察完整度可取 complete、partial 或 unknown，与 HTTP 请求是否成功无关。开始事件中为 NULL',
    usage_status VARCHAR(16) NOT NULL COMMENT '响应事件可取 known、partial、unknown 或 conflict。开始事件在开启正文采集时为 partial 或 unknown，关闭时为 not_applicable',
    usage_eligible TINYINT NOT NULL COMMENT '采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则',
    input_tokens BIGINT NULL COMMENT '输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零',
    input_tokens_source VARCHAR(16) NULL COMMENT '输入 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 estimated 或 unknown，关闭时为 NULL',
    output_tokens BIGINT NULL COMMENT '输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零',
    output_tokens_source VARCHAR(16) NULL COMMENT '输出 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    cached_read_tokens BIGINT NULL COMMENT '缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_read_tokens_source VARCHAR(16) NULL COMMENT '缓存读取 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    cached_write_tokens BIGINT NULL COMMENT '缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_write_tokens_source VARCHAR(16) NULL COMMENT '缓存写入 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    reasoning_tokens BIGINT NULL COMMENT '推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reasoning_tokens_source VARCHAR(16) NULL COMMENT '推理 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    reported_total_tokens BIGINT NULL COMMENT '服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reported_total_tokens_source VARCHAR(16) NULL COMMENT '服务单独上报的总 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    raw_usage_json STRING NOT NULL COMMENT '规范化的用量 JSON，最多 4096 字节。仅保留白名单内的数值字段，排除正文和密钥',
    raw_usage_truncated TINYINT NOT NULL COMMENT '用量 JSON 是否因超出长度限制而被截断。1 表示已截断，0 表示未截断',
    anomaly_codes ARRAY<VARCHAR(64)> NOT NULL COMMENT '按固定列表选取的异常码，已去重并排序，不含错误原文',
    event_json STRING NOT NULL COMMENT '通过校验的规范化事件 JSON，用于重放和核对冲突。包含按配置提取的请求正文字段',
    kafka_topic VARCHAR(249) NULL COMMENT '来源 Kafka topic，仅在通过 Kafka 投递时填写',
    kafka_partition INT NULL COMMENT '来源 Kafka 分区号，仅在通过 Kafka 投递时填写',
    kafka_offset BIGINT NULL COMMENT '消息在来源分区中的 offset，仅在通过 Kafka 投递时填写',
    ingested_at DATETIME(3) NOT NULL COMMENT 'Consumer 或直写的 Observer 确定批次时记录的审计时间（北京时间），不用于确定请求的统计日期',
    observer_source_id CHAR(32) NULL COMMENT 'Observer 持久卷的来源 ID',
    observer_record_id BIGINT NULL COMMENT '该持久卷内的 SQLite 记录 ID'
)
UNIQUE KEY(request_date, observation_id, event_id, payload_hash)
COMMENT '保存计量事件，供明细查询、重放和冲突排查使用。同一事件有多种内容时保留各版本'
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
    observation_id VARCHAR(36) NOT NULL COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    detected_at DATETIME(3) NOT NULL COMMENT 'Consumer 发现冲突或消费缺口的时间（北京时间）'
)
UNIQUE KEY(observation_id)
COMMENT '记录发生冲突的请求。即使原始证据过期，这些请求仍从有效用量中排除'
DISTRIBUTED BY HASH(observation_id) BUCKETS 16
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS metering.ingest_rejections (
    kafka_record_date DATE NOT NULL COMMENT '将 Kafka 消息时间戳换算为北京时间后得到的日期，用于划分拒收分区和计算保留期限',
    kafka_topic VARCHAR(249) NOT NULL COMMENT '事件或处理记录所属的 Kafka topic',
    kafka_partition INT NOT NULL COMMENT 'Kafka 分区号。仅可比较同一 topic、同一分区内的 offset',
    kafka_offset BIGINT NOT NULL COMMENT '消息在 Kafka 分区内的位置，0 也是有效的 offset',
    payload_hash CHAR(64) NOT NULL COMMENT '对被拒收的 Kafka 消息原始 value 字节计算的 SHA-256 摘要，不保存原文',
    reason VARCHAR(64) NOT NULL COMMENT '预定义的原因码，不含原始消息、密钥或错误原文',
    kafka_record_at DATETIME(3) NOT NULL COMMENT '将 Kafka 消息时间戳换算为北京时间后得到的时间，不能用作请求开始时间',
    ingested_at DATETIME(3) NOT NULL COMMENT 'Consumer 或直写的 Observer 确定批次时记录的审计时间（北京时间），不用于确定请求的统计日期'
)
UNIQUE KEY(kafka_record_date, kafka_topic, kafka_partition, kafka_offset, payload_hash)
COMMENT '记录 Kafka 消息被拒收的位置、摘要和原因码，不保存原始消息'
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
    observation_id COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    event_id COMMENT '事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突',
    variant_count COMMENT '所有在线日期分区中，同一观察 ID 和事件 ID 对应的不同内容版本数。仅显示大于 1 的记录',
    payload_hashes COMMENT '同一事件各版本的摘要集合，供排查冲突使用，不含原始消息'
) AS
SELECT observation_id, event_id, COUNT(*) AS variant_count,
       ARRAY_AGG(payload_hash) AS payload_hashes
FROM metering.events_raw
GROUP BY observation_id, event_id
HAVING COUNT(*) > 1;

-- 事件业务明细视图：直接读取原始事件，排除同一事件 ID 的内容冲突并保留请求时的归属和名称快照。
-- 此处仅过滤事件级内容冲突；请求级时间、归属等冲突还需结合 requests.has_conflict 判断。
CREATE VIEW IF NOT EXISTS metering.event_details (
    request_date COMMENT '请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID',
    observation_id COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    event_id COMMENT '事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突',
    payload_hash COMMENT '规范化事件 JSON 的 SHA-256 摘要。相同事件重复写入时去重，内容不同时保留各版本',
    schema_version COMMENT '事件格式版本，当前为 1。Consumer 遇到未知版本时暂停消费相应分区',
    event_type COMMENT 'request_started 表示请求开始，usage_observed 表示观察结果。两者合计一次请求',
    x_request_id COMMENT '网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重',
    logical_request_id COMMENT 'Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重',
    user_id COMMENT '客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL',
    user_agent COMMENT '请求到达时的 User-Agent，未知时为 NULL',
    request_headers COMMENT '白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map',
    observation_scope COMMENT '观察范围固定为 gateway_response，只记录网关可见的响应，无法覆盖所有上游重试',
    producer_id COMMENT '生成事件的 Observer 实例 ID，部署时取 Pod UID',
    gateway_instance_id COMMENT '接收请求的网关实例。格式为命名空间/Pod 名称，旧记录可能使用 Pod UID',
    config_version COMMENT '请求开始时生效的采集配置版本。Observer 和 Consumer 均需登记此版本',
    adapter_id COMMENT '解析响应所用的协议适配器，当前为 chat_completions_v1',
    route_name COMMENT 'Envoy 实际匹配的 HTTP 路由名，读取失败时为 unknown。仅用于诊断，不能据此判断 VirtualService 或归属',
    request_host COMMENT '入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    mapping_status COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    mapping_version COMMENT '服务查询成功后，按 Host、集群、环境、服务和供应商信息计算的 SHA-256 摘要。未知时为 NULL',
    customer_mapping_status COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    customer_mapping_version COMMENT '客户查询成功后，按部署环境信息、API Key ID 和客户信息计算的 SHA-256 摘要。未知时为 NULL',
    service_id COMMENT '服务接口返回的服务 ID。未配置查询或查询失败时为 NULL，不填默认值',
    service_name COMMENT '请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录',
    provider_name COMMENT '请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录',
    customer_name COMMENT '请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录',
    api_key_id COMMENT '客户接口返回的稳定 API Key ID，未知时为 NULL。此字段不保存原始 Bearer token',
    customer_id COMMENT '与 api_key_id 在同一次查询中返回的客户 ID，未知时为 NULL。忽略客户端自报的 ID',
    provider_id COMMENT '服务接口返回的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游',
    identity_status COMMENT '客户信息完整且查询成功时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果',
    request_started_at_ms COMMENT '网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL',
    first_output_elapsed_us COMMENT '从网关收到请求头到首次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL',
    last_output_elapsed_us COMMENT '从网关收到请求头到最后一次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL',
    observation_ended_at_ms COMMENT 'Observer 停止观察的 Unix 毫秒时间戳，可能与业务结束时间不同。开始事件中为 NULL',
    request_finished_at_ms COMMENT '网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL',
    event_created_at_ms COMMENT 'Observer 创建事件的 Unix 毫秒时间戳，不用于确定请求的统计日期',
    request_model COMMENT '从请求正文提取的模型名或 ID，缺失或无效时为 NULL',
    request_body COMMENT 'Observer 按配置从请求正文提取的字段，仅用于开始事件。键为配置别名，值为按长度限制截取的文本，无有效字段时为 NULL',
    response_model COMMENT '服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL',
    http_status COMMENT '网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL',
    upstream_attempt_count COMMENT '网关确认的上游尝试次数，未知时为 NULL。不能据此推算重试消耗的 token',
    response_flags COMMENT '网关响应标志。无法确认或未列入白名单时为 NULL',
    response_code_details COMMENT '白名单内的网关响应诊断码，未知时为 NULL。此字段不保存错误原文',
    business_outcome COMMENT '响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL',
    terminal_observed COMMENT '收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL',
    observation_status COMMENT '观察完整度可取 complete、partial 或 unknown，与 HTTP 请求是否成功无关。开始事件中为 NULL',
    usage_status COMMENT '响应事件可取 known、partial、unknown 或 conflict。开始事件在开启正文采集时为 partial 或 unknown，关闭时为 not_applicable',
    usage_eligible COMMENT '采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则',
    input_tokens COMMENT '输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零',
    input_tokens_source COMMENT '输入 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 estimated 或 unknown，关闭时为 NULL',
    output_tokens COMMENT '输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零',
    output_tokens_source COMMENT '输出 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    cached_read_tokens COMMENT '缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_read_tokens_source COMMENT '缓存读取 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    cached_write_tokens COMMENT '缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_write_tokens_source COMMENT '缓存写入 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    reasoning_tokens COMMENT '推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reasoning_tokens_source COMMENT '推理 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    reported_total_tokens COMMENT '服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reported_total_tokens_source COMMENT '服务单独上报的总 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    ttft_ms COMMENT '从收到请求头到首次有效输出的耗时（毫秒），无法测量时为 NULL',
    tpot_ms COMMENT '每个输出 token 的平均耗时（毫秒）。计算方法为首末有效输出的时间差 ÷ (output_tokens - 1)，无法测量时为 NULL',
    raw_usage_json COMMENT '规范化的用量 JSON，最多 4096 字节。仅保留白名单内的数值字段，排除正文和密钥',
    raw_usage_truncated COMMENT '用量 JSON 是否因超出长度限制而被截断。1 表示已截断，0 表示未截断',
    anomaly_codes COMMENT '按固定列表选取的异常码，已去重并排序，不含错误原文'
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
    request_date COMMENT '请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID',
    observation_id COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    logical_request_id COMMENT 'Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重',
    user_id COMMENT '客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL',
    user_agent COMMENT '请求到达时的 User-Agent，未知时为 NULL',
    request_headers COMMENT '白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map',
    start_variants COMMENT '同一次观察中开始事件的不同版本数。大于 1 表示内容冲突，不能用作调用次数',
    usage_variants COMMENT '同一次观察中结果事件的不同版本数。0 表示未观察到结果，大于 1 表示内容冲突',
    request_started_at_ms COMMENT '网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期',
    x_request_id COMMENT '网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重',
    customer_id COMMENT '与 api_key_id 在同一次查询中返回的客户 ID，未知时为 NULL。忽略客户端自报的 ID',
    service_id COMMENT '服务接口返回的服务 ID。未配置查询或查询失败时为 NULL，不填默认值',
    service_name COMMENT '请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录',
    provider_name COMMENT '请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录',
    customer_name COMMENT '请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录',
    provider_id COMMENT '服务接口返回的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    request_host COMMENT '入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL',
    mapping_status COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    mapping_version COMMENT '服务查询成功后，按 Host、集群、环境、服务和供应商信息计算的 SHA-256 摘要。未知时为 NULL',
    customer_mapping_status COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    customer_mapping_version COMMENT '客户查询成功后，按部署环境信息、API Key ID 和客户信息计算的 SHA-256 摘要。未知时为 NULL',
    response_model COMMENT '服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL',
    usage_status COMMENT '结果事件的用量状态。缺少结果时为 not_observed，存在多个版本时为 conflict',
    observation_status COMMENT '结果事件的观察完整度。缺少结果时为 not_observed，存在多个版本时为 conflict',
    input_tokens COMMENT '输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零',
    output_tokens COMMENT '输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零',
    request_finished_at_ms COMMENT '网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL',
    terminal_observed COMMENT '收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL',
    business_outcome COMMENT '响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL',
    ttft_ms COMMENT '无冲突请求的首次有效输出耗时（毫秒）',
    tpot_ms COMMENT '无冲突请求平均每个输出 token 的耗时（毫秒）',
    has_conflict COMMENT '请求的内容、时间、日期或归属有冲突，或已有持久冲突标记时为 1，否则为 0。统计时排除值为 1 的请求'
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
    request_date COMMENT '请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID',
    observation_id COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    event_id COMMENT '事件 ID 由观察 ID 和后缀 :start 或 :usage 组成。同一 ID 对应不同内容时记为冲突',
    payload_hash COMMENT '规范化事件 JSON 的 SHA-256 摘要。相同事件重复写入时去重，内容不同时保留各版本',
    schema_version COMMENT '事件格式版本，当前为 1。Consumer 遇到未知版本时暂停消费相应分区',
    event_type COMMENT 'request_started 表示请求开始，usage_observed 表示观察结果。两者合计一次请求',
    x_request_id COMMENT '网关看到的 X-Request-Id。允许缺失或重复，仅用于关联，不参与授权和去重',
    logical_request_id COMMENT 'Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重',
    user_id COMMENT '客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL',
    user_agent COMMENT '请求到达时的 User-Agent，未知时为 NULL',
    request_headers COMMENT '白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map',
    observation_scope COMMENT '观察范围固定为 gateway_response，只记录网关可见的响应，无法覆盖所有上游重试',
    producer_id COMMENT '生成事件的 Observer 实例 ID，部署时取 Pod UID',
    gateway_instance_id COMMENT '接收请求的网关实例。格式为命名空间/Pod 名称，旧记录可能使用 Pod UID',
    config_version COMMENT '请求开始时生效的采集配置版本。Observer 和 Consumer 均需登记此版本',
    adapter_id COMMENT '解析响应所用的协议适配器，当前为 chat_completions_v1',
    route_name COMMENT 'Envoy 实际匹配的 HTTP 路由名，读取失败时为 unknown。仅用于诊断，不能据此判断 VirtualService 或归属',
    request_host COMMENT '入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    mapping_status COMMENT '服务解析状态：mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    mapping_version COMMENT '服务查询成功后，按 Host、集群、环境、服务和供应商信息计算的 SHA-256 摘要。未知时为 NULL',
    customer_mapping_status COMMENT '客户解析状态：mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时返回 lookup_not_implemented，配置 HTTP/HTTPS 地址后才发起查询',
    customer_mapping_version COMMENT '客户查询成功后，按部署环境信息、API Key ID 和客户信息计算的 SHA-256 摘要。未知时为 NULL',
    service_id COMMENT '服务接口返回的服务 ID。未配置查询或查询失败时为 NULL，不填默认值',
    service_name COMMENT '请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录',
    provider_name COMMENT '请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录',
    customer_name COMMENT '请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录',
    api_key_id COMMENT '客户接口返回的稳定 API Key ID，未知时为 NULL。此字段不保存原始 Bearer token',
    customer_id COMMENT '与 api_key_id 在同一次查询中返回的客户 ID，未知时为 NULL。忽略客户端自报的 ID',
    provider_id COMMENT '服务接口返回的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游',
    identity_status COMMENT '客户信息完整且查询成功时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果',
    request_started_at_ms COMMENT '网关收到请求头的 Unix 毫秒时间戳。按北京时间换算后确定统计日期',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL',
    first_output_elapsed_us COMMENT '从网关收到请求头到首次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL',
    last_output_elapsed_us COMMENT '从网关收到请求头到最后一次观察到有效生成内容的耗时，单位为微秒，未知时为 NULL',
    observation_ended_at_ms COMMENT 'Observer 停止观察的 Unix 毫秒时间戳，可能与业务结束时间不同。开始事件中为 NULL',
    request_finished_at_ms COMMENT '网关 End 消息中的请求结束时间，单位为 Unix 毫秒。未收到有效 End 时为 NULL',
    event_created_at_ms COMMENT 'Observer 创建事件的 Unix 毫秒时间戳，不用于确定请求的统计日期',
    request_model COMMENT '从请求正文提取的模型名或 ID，缺失或无效时为 NULL',
    response_model COMMENT '服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL',
    http_status COMMENT '网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL',
    upstream_attempt_count COMMENT '网关确认的上游尝试次数，未知时为 NULL。不能据此推算重试消耗的 token',
    response_flags COMMENT '网关响应标志。无法确认或未列入白名单时为 NULL',
    response_code_details COMMENT '白名单内的网关响应诊断码，未知时为 NULL。此字段不保存错误原文',
    business_outcome COMMENT '响应结束状态。response_complete 表示完整结束，stream_incomplete 表示流未完整结束，unknown 表示无法判断。开始事件中为 NULL',
    terminal_observed COMMENT '收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL',
    observation_status COMMENT '观察完整度可取 complete、partial 或 unknown，与 HTTP 请求是否成功无关。开始事件中为 NULL',
    usage_status COMMENT '响应事件可取 known、partial、unknown 或 conflict。开始事件在开启正文采集时为 partial 或 unknown，关闭时为 not_applicable',
    usage_eligible COMMENT '采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则',
    input_tokens COMMENT '输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零',
    input_tokens_source COMMENT '输入 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 estimated 或 unknown，关闭时为 NULL',
    output_tokens COMMENT '输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零',
    output_tokens_source COMMENT '输出 token 总数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    cached_read_tokens COMMENT '缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_read_tokens_source COMMENT '缓存读取 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    cached_write_tokens COMMENT '缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_write_tokens_source COMMENT '缓存写入 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    reasoning_tokens COMMENT '推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reasoning_tokens_source COMMENT '推理 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    reported_total_tokens COMMENT '服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reported_total_tokens_source COMMENT '服务单独上报的总 token 数的来源。响应事件为 reported 或 unknown。开始事件在开启正文采集时为 unknown，关闭时为 NULL',
    ttft_ms COMMENT '从收到请求头到首次有效输出的耗时（毫秒），无法测量时为 NULL',
    tpot_ms COMMENT '每个输出 token 的平均耗时（毫秒）。计算方法为首末有效输出的时间差 ÷ (output_tokens - 1)，无法测量时为 NULL',
    raw_usage_json COMMENT '规范化的用量 JSON，最多 4096 字节。仅保留白名单内的数值字段，排除正文和密钥',
    raw_usage_truncated COMMENT '用量 JSON 是否因超出长度限制而被截断。1 表示已截断，0 表示未截断',
    anomaly_codes COMMENT '按固定列表选取的异常码，已去重并排序，不含错误原文'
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
