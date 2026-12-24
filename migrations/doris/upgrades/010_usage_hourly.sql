-- 适用于已完成 009 的库。暂停 Worker，等待在途任务结束后执行。
ALTER TABLE metering.summary_mv_refresh_runs MODIFY COLUMN period_type COMMENT '统计周期，HOUR 表示按日刷新的小时汇总，DAY 表示日，MONTH 表示月，SCHEDULE 表示每日调度';
ALTER TABLE metering.summary_mv_refresh_state MODIFY COLUMN period_type COMMENT '统计周期，HOUR 表示按日刷新的小时汇总，DAY 表示日，MONTH 表示月，SCHEDULE 表示每日调度';
ALTER TABLE metering.summary_mv_refresh_state MODIFY COMMENT '记录小时、日和月汇总已覆盖的日期及最近一次成功刷新的状态';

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
