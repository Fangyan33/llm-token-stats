-- 执行前先停止 usage-worker，并确认所有刷新任务已结束。此脚本会删除并重建日、月物化视图。
-- 清空刷新状态后，Worker 会从仍在线的原始分区重新汇总。日期通知、刷新审计和原始事件均保留。
TRUNCATE TABLE metering.summary_mv_refresh_state;
DROP MATERIALIZED VIEW IF EXISTS metering.usage_monthly_mv;
DROP MATERIALIZED VIEW IF EXISTS metering.usage_daily_mv;
-- 日用量物化视图：按请求日期及九个维度汇总有效响应记录数与 token 用量。
-- 同一 ID 的名称固定，因此用 MAX 读取三个名称字段，不按名称分组。名称全部未知时返回 NULL。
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
    service_name COMMENT '分组内的服务名称。同一 ID 对应固定名称，用 MAX 取值，全部未知时为 NULL',
    customer_name COMMENT '分组内的供应商名称。同一 ID 对应固定名称，用 MAX 取值，全部未知时为 NULL',
    provider_name COMMENT '分组内的客户名称。同一 ID 对应固定名称，用 MAX 取值，全部未知时为 NULL',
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
       MAX(service_name) AS service_name, MAX(customer_name) AS customer_name, MAX(provider_name) AS provider_name,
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
GROUP BY request_date, cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id, response_model, input_tokens_source;

-- 月用量嵌套物化视图：直接按自然月及相同九个维度累加日物化视图的指标，不重新扫描原始事件。
-- 与日统计一样，用 MAX 读取三个名称字段，不按名称分组。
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
    service_name COMMENT '分组内的服务名称。同一 ID 对应固定名称，用 MAX 取值，全部未知时为 NULL',
    customer_name COMMENT '分组内的供应商名称。同一 ID 对应固定名称，用 MAX 取值，全部未知时为 NULL',
    provider_name COMMENT '分组内的客户名称。同一 ID 对应固定名称，用 MAX 取值，全部未知时为 NULL',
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
       MAX(service_name) AS service_name, MAX(customer_name) AS customer_name, MAX(provider_name) AS provider_name,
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
GROUP BY DATE_TRUNC(request_date, 'month'), cluster_name, deployment_environment, user_id, customer_id, provider_id, api_key_id, service_id, model, usage_source;
