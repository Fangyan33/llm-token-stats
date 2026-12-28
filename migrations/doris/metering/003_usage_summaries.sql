-- 在 Apache Doris 4.1.3 中创建小时、日和月汇总视图和刷新恢复表。

-- BUILD DEFERRED 表示创建时不计算数据。usage-worker 先刷新已结束的日期，再刷新对应月份。

SET time_zone = 'Asia/Shanghai';

-- 请求诊断视图：按请求日期（北京时间）和观察 ID 合并开始与结果事件，派生模型、用量来源及统计资格。
-- 保留未知归属和冲突标识，供请求诊断查询；资格判断不修改原始事件。
CREATE VIEW IF NOT EXISTS metering.request_statistics (
    request_date COMMENT '请求开始日期。将 request_started_at_ms 换算为北京时间，忽略事件到达时间和 UUID',
    observation_id COMMENT 'Observer 为本次观察生成的 UUIDv4，用于关联事件，也用作 Kafka key',
    logical_request_id COMMENT 'Wasm 按配置读取的客户端请求 ID。允许缺失或重复，不参与内部去重',
    user_id COMMENT '客户端上报的用户 ID。按配置顺序从候选请求头中提取，仅用于统计，未知时为 NULL',
    user_agent COMMENT '请求到达时的 User-Agent，未知时为 NULL',
    request_headers COMMENT '白名单内的请求头。键为小写头名，值为字符串。没有有效项时返回空 Map',
    start_variants COMMENT '同一次观察中开始事件的不同版本数。大于 1 表示内容冲突，不能用作调用次数',
    usage_variants COMMENT '同一次观察中结果事件的不同版本数。0 表示未观察到结果，大于 1 表示内容冲突',
    started_count COMMENT '同一天内同一观察 ID 对应的不同开始时间数。大于 1 表示时间冲突',
    identity_count COMMENT '同一天内同一观察 ID 对应的不同快照数。按归属、部署和用户信息等 17 项比较，大于 1 表示冲突',
    name_count COMMENT '同一请求对应的不同名称组合数。大于 1 表示名称冲突',
    customer_id COMMENT '客户查询或认证返回的客户 ID，未知为 NULL，不影响密钥摘要',
    provider_id COMMENT '服务查询或独立网关提供的供应商 ID，未知时为 NULL。无法据此确定实际执行请求的下游',
    api_key_id COMMENT '有效请求密钥的 SHA-256 小写十六进制摘要，缺失或非法为 NULL，历史值可能为客户接口 ID',
    service_id COMMENT '服务查询或独立网关提供的服务 ID，未知时为 NULL',
    service_name COMMENT '请求发生时的服务名称，未知时为 NULL。后续更名不影响历史记录',
    provider_name COMMENT '请求发生时的供应商名称，未知时为 NULL。后续更名不影响历史记录',
    customer_name COMMENT '请求发生时的客户名称，未知时为 NULL。后续更名不影响历史记录',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    request_host COMMENT '入口 DNS 域名。转为小写并去掉端口和末尾的点，格式无效时为 NULL',
    mapping_status COMMENT '服务解析状态：local、mapped、unknown_host、invalid_host、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值',
    mapping_version COMMENT '按来源、集群、环境及服务归属计算的 SHA-256 摘要。未知时为 NULL',
    customer_mapping_status COMMENT '客户解析状态：auth、mapped、unknown_api_key、invalid_api_key、lookup_not_implemented、lookup_timeout、lookup_unavailable、lookup_invalid_response、lookup_overloaded、lookup_rate_limited。URI 为空时使用本地来源，未获得身份时保留空值',
    customer_mapping_version COMMENT '按客户来源、部署环境、密钥摘要和客户 ID 计算的 SHA-256 摘要。未知时为 NULL',
    identity_status COMMENT '密钥摘要和客户信息完整时为 known，否则为 invalid。此状态只描述客户归属，不代表鉴权结果',
    request_model COMMENT '从请求正文提取的模型名或 ID，缺失或无效时为 NULL',
    response_model COMMENT '服务在响应中返回的模型名或 ID，可能与请求模型不同。缺失或无效时为 NULL',
    usage_eligible COMMENT '采集端的用量质量标记。1 表示通过检查，0 表示未通过。日、月汇总和计费各有独立的判断规则',
    http_status COMMENT '网关看到的 HTTP 响应状态码。开始事件或状态码未知时为 NULL',
    terminal_observed COMMENT '收到有效的网关 End 时为 1，否则为 0。值为 0 时请求结束时间必须为 NULL',
    input_tokens COMMENT '输入 token 总数。已含缓存读写，请勿重复相加。NULL 表示未知，0 表示已知为零',
    output_tokens COMMENT '输出 token 总数。已含推理用量，请勿重复相加。NULL 表示未知，0 表示已知为零',
    input_tokens_source COMMENT '输入 token 来源取自结果事件，可为 reported 或 unknown。只有开始事件时为 NULL',
    output_tokens_source COMMENT '输出 token 来源取自结果事件，可为 reported 或 unknown。只有开始事件时为 NULL',
    cached_read_tokens COMMENT '缓存读取 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    cached_write_tokens COMMENT '缓存写入 token 数。已计入输入总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reasoning_tokens COMMENT '推理 token 数。已计入输出总数，请勿重复相加。NULL 表示未知，0 表示已知为零',
    reported_total_tokens COMMENT '服务单独上报的总 token 数。与输入、输出总数分开记录，请勿重复相加。NULL 表示未知，0 表示已知为零',
    statistics_usage_eligible COMMENT '按当前质量规则重新检查结果事件，供请求诊断使用。客户身份未知不影响判断，原始事件保持不变',
    has_conflict COMMENT '同一天内事件版本、时间或归属冲突，或已有跨日期冲突标记时为 1，否则为 0。此标记用于请求诊断',
    model COMMENT '统计时优先使用响应模型，其次使用请求模型。两者均缺失时用空字符串表示未知',
    usage_source COMMENT '按用量来源分组，可取 reported、unknown、missing 或 mixed。estimated_model 和 estimated_generic 为预留的估算类别',
    request_started_at_ms COMMENT '请求开始时间，Unix 毫秒',
    business_outcome COMMENT '响应结束状态，未收到结果时为 NULL',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL'
) AS
SELECT a.request_date, a.observation_id, a.logical_request_id, a.user_id, a.user_agent, a.request_headers,
       a.start_variants, a.usage_variants, a.started_count, a.identity_count, a.name_count, a.customer_id,
       a.provider_id, a.api_key_id, a.service_id, a.service_name, a.provider_name, a.customer_name,
       a.cluster_name, a.deployment_environment, a.request_host, a.mapping_status, a.mapping_version,
       a.customer_mapping_status, a.customer_mapping_version, a.identity_status, a.request_model,
       a.response_model, a.usage_eligible, a.http_status, a.terminal_observed, a.input_tokens,
       a.output_tokens, a.input_tokens_source, a.output_tokens_source, a.cached_read_tokens,
       a.cached_write_tokens, a.reasoning_tokens, a.reported_total_tokens, a.statistics_usage_eligible,
       CASE WHEN a.start_variants > 1 OR a.usage_variants > 1
                 OR a.started_count > 1 OR a.identity_count > 1 OR a.name_count > 1
                 OR c.observation_id IS NOT NULL THEN 1 ELSE 0 END AS has_conflict,
       COALESCE(NULLIF(a.response_model, ''), NULLIF(a.request_model, ''), '') AS model,
       CASE WHEN a.usage_variants = 0 THEN 'missing'
            WHEN a.input_tokens IS NULL OR a.output_tokens IS NULL THEN 'unknown'
            WHEN a.input_tokens_source = 'reported' AND a.output_tokens_source = 'reported' THEN 'reported'
            WHEN a.input_tokens_source = 'estimated_model' AND a.output_tokens_source = 'estimated_model' THEN 'estimated_model'
            WHEN a.input_tokens_source = 'estimated_generic' AND a.output_tokens_source = 'estimated_generic' THEN 'estimated_generic'
            ELSE 'mixed' END AS usage_source,
       a.request_started_at_ms, a.business_outcome, a.response_streaming
FROM (
    SELECT request_date, observation_id, MAX(logical_request_id) AS logical_request_id, MAX(user_id) AS user_id, ANY_VALUE(user_agent) AS user_agent, ANY_VALUE(request_headers) AS request_headers,
           SUM(CASE WHEN event_type = 'request_started' THEN 1 ELSE 0 END) AS start_variants,
           SUM(CASE WHEN event_type = 'usage_observed' THEN 1 ELSE 0 END) AS usage_variants,
           -- Doris 4.1.3 会将多个 COUNT DISTINCT 改写为连接，导致请求小时物化视图无法追踪日期分区。
           MULTI_DISTINCT_COUNT(request_started_at_ms) AS started_count,
           MULTI_DISTINCT_COUNT(CAST(JSON_ARRAY(service_id, provider_id, api_key_id, customer_id, identity_status, config_version, gateway_instance_id, adapter_id, x_request_id, logical_request_id, cluster_name, deployment_environment, mapping_status, mapping_version, customer_mapping_status, customer_mapping_version, user_id) AS STRING)) AS identity_count,
           MULTI_DISTINCT_COUNT(CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) AS name_count,
           MAX(customer_id) AS customer_id, MAX(provider_id) AS provider_id,
           MAX(api_key_id) AS api_key_id, MAX(service_id) AS service_id,
           CASE WHEN MULTI_DISTINCT_COUNT(CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) = 1 THEN MAX(service_name) END AS service_name,
           CASE WHEN MULTI_DISTINCT_COUNT(CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) = 1 THEN MAX(provider_name) END AS provider_name,
           CASE WHEN MULTI_DISTINCT_COUNT(CAST(JSON_ARRAY(service_name, provider_name, customer_name) AS STRING)) = 1 THEN MAX(customer_name) END AS customer_name,
           MAX(cluster_name) AS cluster_name, MAX(deployment_environment) AS deployment_environment, MAX(request_host) AS request_host, MAX(mapping_status) AS mapping_status, MAX(mapping_version) AS mapping_version, MAX(customer_mapping_status) AS customer_mapping_status, MAX(customer_mapping_version) AS customer_mapping_version,
           MAX(identity_status) AS identity_status,
           MAX(request_model) AS request_model,
           MAX(CASE WHEN event_type = 'usage_observed' THEN response_model END) AS response_model,
           MAX(CASE WHEN event_type = 'usage_observed' THEN usage_eligible END) AS usage_eligible,
           MAX(CASE WHEN event_type = 'usage_observed' THEN http_status END) AS http_status,
           MAX(CASE WHEN event_type = 'usage_observed' THEN terminal_observed END) AS terminal_observed,
           MAX(CASE WHEN event_type = 'usage_observed' THEN input_tokens END) AS input_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN output_tokens END) AS output_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN input_tokens_source END) AS input_tokens_source,
           MAX(CASE WHEN event_type = 'usage_observed' THEN output_tokens_source END) AS output_tokens_source,
           MAX(CASE WHEN event_type = 'usage_observed' THEN cached_read_tokens END) AS cached_read_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN cached_write_tokens END) AS cached_write_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN reasoning_tokens END) AS reasoning_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' THEN reported_total_tokens END) AS reported_total_tokens,
           MAX(CASE WHEN event_type = 'usage_observed' AND observation_status = 'complete' AND terminal_observed = 1 AND usage_status = 'known' AND input_tokens IS NOT NULL AND output_tokens IS NOT NULL AND SIZE(ARRAY_EXCEPT(anomaly_codes, ['invalid_model', 'identity_invalid'])) = 0 THEN 1 ELSE 0 END) AS statistics_usage_eligible,
           MIN(request_started_at_ms) AS request_started_at_ms,
           MAX(CASE WHEN event_type = 'usage_observed' THEN business_outcome END) AS business_outcome,
           MAX(CASE WHEN event_type = 'usage_observed' THEN response_streaming END) AS response_streaming
    FROM metering.events_raw
    GROUP BY request_date, observation_id
) a
LEFT JOIN metering.request_conflict_ids c ON a.observation_id = c.observation_id;

-- 日用量物化视图：按请求日期及十二个维度汇总有效响应记录数与 token 用量。
-- 服务、供应商、客户的 ID 和名称分别参与分组。
-- usage-worker 只刷新已结束的日期。整体统计包含归属未知的请求，客户和 API Key 报表需排除对应 ID 未知的记录。
CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_daily_mv (
    request_date COMMENT '按北京时间计算的请求日期',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    output_tokens COMMENT '分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    total_tokens COMMENT '分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加',
    cached_read_tokens COMMENT '分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_write_tokens COMMENT '分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reasoning_tokens COMMENT '分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reported_total_tokens COMMENT '分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_read_known_requests COMMENT '分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求',
    cached_write_known_requests COMMENT '分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求',
    reasoning_known_requests COMMENT '分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求',
    reported_total_known_requests COMMENT '分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求'
)
BUILD DEFERRED
REFRESH AUTO ON MANUAL
COMMENT '按天汇总有效用量，保留归属未知的记录。仅手动刷新已结束的日期'
PARTITION BY (request_date)
DISTRIBUTED BY HASH(customer_id, api_key_id, service_id) BUCKETS 8
PROPERTIES (
    "use_for_rewrite" = "false",
    "refresh_partition_num" = "1"
) AS
SELECT request_date, cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name,
       response_model AS model,
       input_tokens_source AS usage_source,
       COUNT(*) AS usage_record_count,
       SUM(CAST(input_tokens AS DECIMAL(38, 0))) AS input_tokens,
       SUM(CAST(output_tokens AS DECIMAL(38, 0))) AS output_tokens,
       SUM(CAST(input_tokens AS DECIMAL(38, 0)) + CAST(output_tokens AS DECIMAL(38, 0))) AS total_tokens,
       SUM(CAST(cached_read_tokens AS DECIMAL(38, 0))) AS cached_read_tokens,
       SUM(CAST(cached_write_tokens AS DECIMAL(38, 0))) AS cached_write_tokens,
       SUM(CAST(reasoning_tokens AS DECIMAL(38, 0))) AS reasoning_tokens,
       SUM(CAST(reported_total_tokens AS DECIMAL(38, 0))) AS reported_total_tokens,
       COUNT(cached_read_tokens) AS cached_read_known_requests,
       COUNT(cached_write_tokens) AS cached_write_known_requests,
       COUNT(reasoning_tokens) AS reasoning_known_requests,
       COUNT(reported_total_tokens) AS reported_total_known_requests
FROM metering.usage_effective
GROUP BY request_date, cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id, service_name, customer_name, provider_name, response_model, input_tokens_source;

-- 月用量嵌套物化视图：直接按自然月及相同十二个维度累加日物化视图的指标，不重新扫描原始事件。
-- 月统计保留日统计的全部分组维度。
-- 由 usage-worker 在相关日统计成功后刷新，当前月累计到昨日；全未知用量保持 NULL，已知零保持 0。
CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_monthly_mv (
    request_month COMMENT '统计月份的第一天，按北京时间计算',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    output_tokens COMMENT '分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    total_tokens COMMENT '分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加',
    cached_read_tokens COMMENT '分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_write_tokens COMMENT '分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reasoning_tokens COMMENT '分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reported_total_tokens COMMENT '分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_read_known_requests COMMENT '分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求',
    cached_write_known_requests COMMENT '分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求',
    reasoning_known_requests COMMENT '分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求',
    reported_total_known_requests COMMENT '分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求'
)
BUILD DEFERRED
REFRESH AUTO ON MANUAL
COMMENT '按自然月累加已确认的日汇总结果'
PARTITION BY (request_month)
DISTRIBUTED BY HASH(customer_id, api_key_id, service_id) BUCKETS 8
PROPERTIES (
    "use_for_rewrite" = "false",
    "refresh_partition_num" = "1"
) AS
SELECT DATE_TRUNC(request_date, 'month') AS request_month, cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name,
       model, usage_source,
       SUM(usage_record_count) AS usage_record_count,
       SUM(input_tokens) AS input_tokens,
       SUM(output_tokens) AS output_tokens,
       SUM(total_tokens) AS total_tokens,
       SUM(cached_read_tokens) AS cached_read_tokens,
       SUM(cached_write_tokens) AS cached_write_tokens,
       SUM(reasoning_tokens) AS reasoning_tokens,
       SUM(reported_total_tokens) AS reported_total_tokens,
       SUM(cached_read_known_requests) AS cached_read_known_requests,
       SUM(cached_write_known_requests) AS cached_write_known_requests,
       SUM(reasoning_known_requests) AS reasoning_known_requests,
       SUM(reported_total_known_requests) AS reported_total_known_requests
FROM metering.usage_daily_mv
GROUP BY DATE_TRUNC(request_date, 'month'), cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id, service_name, customer_name, provider_name, model, usage_source;

CREATE TABLE IF NOT EXISTS metering.summary_mv_refresh_runs (
    period_type VARCHAR(8) NOT NULL COMMENT '统计周期，HOUR 表示小时用量，REQ_HOUR 表示小时请求，DAY 表示日，MONTH 表示月，SCHEDULE 表示每日调度',
    period_start DATE NOT NULL COMMENT '统计周期的开始日期（北京时间）',
    refresh_id VARCHAR(36) NOT NULL COMMENT '本次刷新任务的唯一标识（UUID）',
    status VARCHAR(16) NOT NULL COMMENT '刷新任务状态，可取 PENDING、RUNNING、SUCCEEDED、FAILED 或 UNCERTAIN',
    record_json STRING NOT NULL COMMENT '恢复任务所需的输入摘要、分区、Doris 任务 ID 等信息，不含正文或密钥',
    updated_at DATETIME(3) NOT NULL COMMENT '最近一次状态变更的时间（北京时间）'
)
UNIQUE KEY(period_type, period_start, refresh_id)
COMMENT '保存物化视图刷新记录，供审计和中断后恢复使用'
DISTRIBUTED BY HASH(period_type) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS metering.summary_mv_refresh_inputs (
    stat_date DATE NOT NULL COMMENT '需要刷新的请求日期（北京时间）',
    refresh_id VARCHAR(36) NOT NULL COMMENT '将此通知纳入计算的日刷新任务 UUID',
    notification_id CHAR(64) NOT NULL COMMENT '本次日刷新读取的通知 ID，记录后保持不变'
)
UNIQUE KEY(stat_date, refresh_id, notification_id)
COMMENT '记录每次日刷新读取的通知。任务成功后才将这些通知标为已处理'
DISTRIBUTED BY HASH(stat_date) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS metering.summary_mv_refresh_state (
    period_type VARCHAR(8) NOT NULL COMMENT '统计周期，HOUR 表示小时用量，REQ_HOUR 表示小时请求，DAY 表示日，MONTH 表示月，SCHEDULE 表示每日调度',
    period_start DATE NOT NULL COMMENT '统计周期的开始日期（北京时间）',
    status VARCHAR(16) NOT NULL COMMENT '统计周期的刷新状态，可取 PENDING、RUNNING、UNCERTAIN、FAILED、SUCCEEDED、GAP 或 EXPIRED',
    record_json STRING NOT NULL COMMENT '记录最近成功的版本、已统计范围、当前任务及月汇总依赖的各日版本',
    updated_at DATETIME(3) NOT NULL COMMENT '最近一次状态变更的时间（北京时间）'
)
UNIQUE KEY(period_type, period_start)
COMMENT '记录小时、日和月汇总已覆盖的日期及最近一次成功刷新的状态'
DISTRIBUTED BY HASH(period_type) BUCKETS 4
PROPERTIES ("enable_unique_key_merge_on_write" = "true");

-- 小时汇总使用北京时间会话。查询视图仅展示成功覆盖的完整小时。
SET time_zone = 'Asia/Shanghai';

CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_hourly_mv (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    output_tokens COMMENT '分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    total_tokens COMMENT '分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加',
    cached_read_tokens COMMENT '分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_write_tokens COMMENT '分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reasoning_tokens COMMENT '分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reported_total_tokens COMMENT '分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_read_known_requests COMMENT '分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求',
    cached_write_known_requests COMMENT '分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求',
    reasoning_known_requests COMMENT '分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求',
    reported_total_known_requests COMMENT '分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求'
)
BUILD DEFERRED
REFRESH AUTO ON MANUAL
COMMENT '按请求开始小时汇总有效用量。按天刷新，查询已结束小时请使用 usage_hourly'
PARTITION BY (request_date)
DISTRIBUTED BY HASH(customer_id, api_key_id, service_id) BUCKETS 8
PROPERTIES (
    "use_for_rewrite" = "false",
    "refresh_partition_num" = "1"
) AS
SELECT request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24) AS request_hour,
       cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name,
       response_model AS model,
       input_tokens_source AS usage_source,
       COUNT(*) AS usage_record_count,
       SUM(CAST(input_tokens AS DECIMAL(38, 0))) AS input_tokens,
       SUM(CAST(output_tokens AS DECIMAL(38, 0))) AS output_tokens,
       SUM(CAST(input_tokens AS DECIMAL(38, 0)) + CAST(output_tokens AS DECIMAL(38, 0))) AS total_tokens,
       SUM(CAST(cached_read_tokens AS DECIMAL(38, 0))) AS cached_read_tokens,
       SUM(CAST(cached_write_tokens AS DECIMAL(38, 0))) AS cached_write_tokens,
       SUM(CAST(reasoning_tokens AS DECIMAL(38, 0))) AS reasoning_tokens,
       SUM(CAST(reported_total_tokens AS DECIMAL(38, 0))) AS reported_total_tokens,
       COUNT(cached_read_tokens) AS cached_read_known_requests,
       COUNT(cached_write_tokens) AS cached_write_known_requests,
       COUNT(reasoning_tokens) AS reasoning_known_requests,
       COUNT(reported_total_tokens) AS reported_total_known_requests
FROM metering.usage_effective
GROUP BY request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24),
         cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id, service_name, customer_name, provider_name, response_model, input_tokens_source;

CREATE VIEW IF NOT EXISTS metering.usage_hourly (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    output_tokens COMMENT '分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    total_tokens COMMENT '分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加',
    cached_read_tokens COMMENT '分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_write_tokens COMMENT '分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reasoning_tokens COMMENT '分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reported_total_tokens COMMENT '分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_read_known_requests COMMENT '分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求',
    cached_write_known_requests COMMENT '分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求',
    reasoning_known_requests COMMENT '分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求',
    reported_total_known_requests COMMENT '分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求'
) AS
SELECT h.*
FROM metering.usage_hourly_mv h
JOIN metering.summary_mv_refresh_state s ON s.period_type = 'HOUR' AND s.period_start = h.request_date
WHERE s.status = 'SUCCEEDED'
  AND h.request_hour < CAST(JSON_EXTRACT_STRING(s.record_json, '$.coverage_end') AS DATETIME);

-- 请求小时汇总按请求开始时间分组，不要求有有效用量。
CREATE MATERIALIZED VIEW IF NOT EXISTS metering.request_hourly_mv (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '优先使用响应模型，其次为请求模型，均未知时为空字符串',
    http_status COMMENT '网关观察到的 HTTP 状态码，未知时为 NULL',
    business_outcome COMMENT '响应结束状态，未收到结果时为 NULL',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL',
    request_count COMMENT '无冲突观察数，包含没有有效用量或尚未观察到结果的请求'
)
BUILD DEFERRED
REFRESH AUTO ON MANUAL
COMMENT '按请求开始小时、归属和响应状态统计无冲突请求数'
PARTITION BY (request_date)
DISTRIBUTED BY HASH(customer_id, api_key_id, service_id) BUCKETS 8
PROPERTIES (
    "use_for_rewrite" = "false",
    "refresh_partition_num" = "1"
) AS
SELECT request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24) AS request_hour,
       cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name, model, http_status, business_outcome, response_streaming,
       COUNT(*) AS request_count
FROM metering.request_statistics
WHERE has_conflict = 0
GROUP BY request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24),
       cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name, model, http_status, business_outcome, response_streaming;

CREATE VIEW IF NOT EXISTS metering.request_hourly (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '优先使用响应模型，其次为请求模型，均未知时为空字符串',
    http_status COMMENT '网关观察到的 HTTP 状态码，未知时为 NULL',
    business_outcome COMMENT '响应结束状态，未收到结果时为 NULL',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL',
    request_count COMMENT '无冲突观察数，包含没有有效用量或尚未观察到结果的请求'
) AS
SELECT h.*
FROM metering.request_hourly_mv h
JOIN metering.summary_mv_refresh_state s ON s.period_type = 'REQ_HOUR' AND s.period_start = h.request_date
WHERE s.status = 'SUCCEEDED'
  AND h.request_hour < CAST(JSON_EXTRACT_STRING(s.record_json, '$.coverage_end') AS DATETIME);

-- 实时小时统计仅补北京时间今天未发布的小时。已发布小时的迟到事件由 Worker 后续重算。
CREATE VIEW IF NOT EXISTS metering.usage_hourly_realtime (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    output_tokens COMMENT '分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    total_tokens COMMENT '分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加',
    cached_read_tokens COMMENT '分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_write_tokens COMMENT '分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reasoning_tokens COMMENT '分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reported_total_tokens COMMENT '分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_read_known_requests COMMENT '分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求',
    cached_write_known_requests COMMENT '分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求',
    reasoning_known_requests COMMENT '分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求',
    reported_total_known_requests COMMENT '分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求'
) AS
SELECT request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24) AS request_hour,
       cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name,
       response_model AS model,
       input_tokens_source AS usage_source,
       COUNT(*) AS usage_record_count,
       SUM(CAST(input_tokens AS DECIMAL(38, 0))) AS input_tokens,
       SUM(CAST(output_tokens AS DECIMAL(38, 0))) AS output_tokens,
       SUM(CAST(input_tokens AS DECIMAL(38, 0)) + CAST(output_tokens AS DECIMAL(38, 0))) AS total_tokens,
       SUM(CAST(cached_read_tokens AS DECIMAL(38, 0))) AS cached_read_tokens,
       SUM(CAST(cached_write_tokens AS DECIMAL(38, 0))) AS cached_write_tokens,
       SUM(CAST(reasoning_tokens AS DECIMAL(38, 0))) AS reasoning_tokens,
       SUM(CAST(reported_total_tokens AS DECIMAL(38, 0))) AS reported_total_tokens,
       COUNT(cached_read_tokens) AS cached_read_known_requests,
       COUNT(cached_write_tokens) AS cached_write_known_requests,
       COUNT(reasoning_tokens) AS reasoning_known_requests,
       COUNT(reported_total_tokens) AS reported_total_known_requests
FROM metering.usage_effective
LEFT JOIN metering.summary_mv_refresh_state s
  ON s.period_type = 'HOUR' AND s.period_start = request_date AND s.status = 'SUCCEEDED'
WHERE request_date = CAST(HOURS_ADD(UTC_TIMESTAMP(), 8) AS DATE)
  AND HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24)
      >= COALESCE(CAST(JSON_EXTRACT_STRING(s.record_json, '$.coverage_end') AS DATETIME), CAST(request_date AS DATETIME))
GROUP BY request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24),
         cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id, service_name, customer_name, provider_name, response_model, input_tokens_source;

CREATE VIEW IF NOT EXISTS metering.usage_hourly_all (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的用量',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的用量',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '分组内有效响应的输入 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    output_tokens COMMENT '分组内有效响应的输出 token 总数之和。全部未知时为 NULL，已知为零时保留 0',
    total_tokens COMMENT '分组内有效响应的输入和输出 token 数之和。全部未知时为 NULL，缓存和推理等子项不重复累加',
    cached_read_tokens COMMENT '分组内有效响应的缓存读取 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_write_tokens COMMENT '分组内有效响应的缓存写入 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reasoning_tokens COMMENT '分组内有效响应的推理 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    reported_total_tokens COMMENT '分组内有效响应的服务单独上报的总 token 数之和。全部未知时为 NULL，已知为零时保留 0',
    cached_read_known_requests COMMENT '分组内缓存读取 token 数有值的有效请求数，包含上报值为 0 的请求',
    cached_write_known_requests COMMENT '分组内缓存写入 token 数有值的有效请求数，包含上报值为 0 的请求',
    reasoning_known_requests COMMENT '分组内推理 token 数有值的有效请求数，包含上报值为 0 的请求',
    reported_total_known_requests COMMENT '分组内服务单独上报的总 token 数有值的有效请求数，包含上报值为 0 的请求'
) AS
SELECT * FROM metering.usage_hourly
UNION ALL
SELECT * FROM metering.usage_hourly_realtime;

CREATE VIEW IF NOT EXISTS metering.request_hourly_realtime (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '优先使用响应模型，其次为请求模型，均未知时为空字符串',
    http_status COMMENT '网关观察到的 HTTP 状态码，未知时为 NULL',
    business_outcome COMMENT '响应结束状态，未收到结果时为 NULL',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL',
    request_count COMMENT '无冲突观察数，包含没有有效用量或尚未观察到结果的请求'
) AS
SELECT request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24) AS request_hour,
       cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name, model, http_status, business_outcome, response_streaming,
       COUNT(*) AS request_count
FROM metering.request_statistics
LEFT JOIN metering.summary_mv_refresh_state s
  ON s.period_type = 'REQ_HOUR' AND s.period_start = request_date AND s.status = 'SUCCEEDED'
WHERE request_date = CAST(HOURS_ADD(UTC_TIMESTAMP(), 8) AS DATE)
  AND has_conflict = 0
  AND HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24)
      >= COALESCE(CAST(JSON_EXTRACT_STRING(s.record_json, '$.coverage_end') AS DATETIME), CAST(request_date AS DATETIME))
GROUP BY request_date, HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24),
       cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id,
       service_name, customer_name, provider_name, model, http_status, business_outcome, response_streaming;

CREATE VIEW IF NOT EXISTS metering.request_hourly_all (
    request_date COMMENT '按北京时间计算的请求日期',
    request_hour COMMENT '北京时间请求开始小时的整点，包含该整点，不含下一整点',
    cluster_name COMMENT 'Observer 配置中的集群名，业务请求无法覆盖',
    deployment_environment COMMENT 'Observer 配置中的部署环境，取值为 prd、stg 或 dev',
    user_id COMMENT '客户端上报的用户 ID。未知时为 NULL，整体统计仍包含这些请求',
    customer_id COMMENT '客户 ID。未知时为 NULL，生成客户报表时需排除这些记录',
    provider_id COMMENT '供应商 ID。未知时为 NULL。供应商已知时，即使客户未知也计入该供应商的请求',
    api_key_id COMMENT '稳定的 API Key ID。未知时为 NULL，生成 API Key 报表时需排除这些记录',
    service_id COMMENT '服务 ID。未知时为 NULL。服务已知时，即使客户未知也计入该服务的请求',
    service_name COMMENT '服务名称，与 ID 一起参与分组，未知时为 NULL',
    customer_name COMMENT '客户名称，与 ID 一起参与分组，未知时为 NULL',
    provider_name COMMENT '供应商名称，与 ID 一起参与分组，未知时为 NULL',
    model COMMENT '优先使用响应模型，其次为请求模型，均未知时为空字符串',
    http_status COMMENT '网关观察到的 HTTP 状态码，未知时为 NULL',
    business_outcome COMMENT '响应结束状态，未收到结果时为 NULL',
    response_streaming COMMENT '是否为流式响应，未知时为 NULL',
    request_count COMMENT '无冲突观察数，包含没有有效用量或尚未观察到结果的请求'
) AS
SELECT * FROM metering.request_hourly
UNION ALL
SELECT * FROM metering.request_hourly_realtime;
