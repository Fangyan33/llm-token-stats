-- 停止 usage-worker 并确认没有运行中的刷新任务后执行。重建后从在线原始分区重新生成汇总。
-- 清空覆盖状态使 Worker 重算在线日期；通知、刷新审计和原始事件保留。
TRUNCATE TABLE metering.summary_mv_refresh_state;
DROP MATERIALIZED VIEW IF EXISTS metering.usage_monthly_mv;
DROP MATERIALIZED VIEW IF EXISTS metering.usage_daily_mv;
-- 日用量物化视图：按请求日期及九个维度汇总有效响应记录数与 token 用量。
-- 同一 ID 的名称固定，三个名称字段按 MAX 带出，不加入分组；全未知名称保持 NULL。
-- 由 usage-worker 仅刷新已结束日期；公共统计保留未知归属，客户及 API Key 报表需过滤对应未知 ID。
CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_daily_mv (
    request_date COMMENT '北京时间请求日期',
    cluster_name COMMENT 'Observer 配置固定的集群名称，业务请求不能覆盖',
    deployment_environment COMMENT 'Observer 固定部署环境：prd、stg 或 dev',
    user_id COMMENT '客户端用户 ID 统计维度；未知保持 NULL，整体统计保留未知用户',
    customer_id COMMENT '客户统计维度；未知保持 NULL，客户报表需过滤未知归属',
    provider_id COMMENT '供应商统计维度；未知保持 NULL，已知供应商统计包含客户未知请求',
    api_key_id COMMENT '稳定 API Key 统计维度；未知保持 NULL，API Key 报表需过滤未知归属',
    service_id COMMENT '服务统计维度；未知保持 NULL，已知服务统计包含客户未知请求',
    service_name COMMENT '分组内服务名称快照；同一服务 ID 名称固定，取 MAX，未知为 NULL',
    customer_name COMMENT '分组内客户名称快照；同一客户 ID 名称固定，取 MAX，未知为 NULL',
    provider_name COMMENT '分组内供应商名称快照；同一供应商 ID 名称固定，取 MAX，未知为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '有效统计候选的输入 token 总量之和；无已知贡献保持 NULL，已知零保持 0',
    output_tokens COMMENT '有效统计候选的输出 token 总量之和；无已知贡献保持 NULL，已知零保持 0',
    total_tokens COMMENT '有效统计候选的输入加输出 token 总量之和；全部未知保持 NULL，不包含子项重复相加',
    cached_read_tokens COMMENT '有效统计候选的输入中的缓存读取 token 子项之和；无已知贡献保持 NULL，已知零保持 0',
    cached_write_tokens COMMENT '有效统计候选的输入中的缓存写入 token 子项之和；无已知贡献保持 NULL，已知零保持 0',
    reasoning_tokens COMMENT '有效统计候选的输出中的推理 token 子项之和；无已知贡献保持 NULL，已知零保持 0',
    reported_total_tokens COMMENT '有效统计候选的服务单独上报的总 token 数之和；无已知贡献保持 NULL，已知零保持 0',
    cached_read_known_requests COMMENT '该分组有效统计候选中 输入中的缓存读取 token 子项非 NULL 的请求数',
    cached_write_known_requests COMMENT '该分组有效统计候选中 输入中的缓存写入 token 子项非 NULL 的请求数',
    reasoning_known_requests COMMENT '该分组有效统计候选中 输出中的推理 token 子项非 NULL 的请求数',
    reported_total_known_requests COMMENT '该分组有效统计候选中 服务单独上报的总 token 数非 NULL 的请求数'
)
BUILD DEFERRED
REFRESH AUTO ON MANUAL
COMMENT '日用量异步物化视图；含未知归属，按已结束日期手动刷新'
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
-- 三个名称字段继续按 MAX 带出，与日统计使用相同口径，不加入分组。
-- 由 usage-worker 在相关日统计成功后刷新，当前月累计到昨日；全未知用量保持 NULL，已知零保持 0。
CREATE MATERIALIZED VIEW IF NOT EXISTS metering.usage_monthly_mv (
    request_month COMMENT '统计月对应的 北京时间 自然月首日',
    cluster_name COMMENT 'Observer 配置固定的集群名称，业务请求不能覆盖',
    deployment_environment COMMENT 'Observer 固定部署环境：prd、stg 或 dev',
    user_id COMMENT '客户端用户 ID 统计维度；未知保持 NULL，整体统计保留未知用户',
    customer_id COMMENT '客户统计维度；未知保持 NULL，客户报表需过滤未知归属',
    provider_id COMMENT '供应商统计维度；未知保持 NULL，已知供应商统计包含客户未知请求',
    api_key_id COMMENT '稳定 API Key 统计维度；未知保持 NULL，API Key 报表需过滤未知归属',
    service_id COMMENT '服务统计维度；未知保持 NULL，已知服务统计包含客户未知请求',
    service_name COMMENT '分组内服务名称快照；同一服务 ID 名称固定，取 MAX，未知为 NULL',
    customer_name COMMENT '分组内客户名称快照；同一客户 ID 名称固定，取 MAX，未知为 NULL',
    provider_name COMMENT '分组内供应商名称快照；同一供应商 ID 名称固定，取 MAX，未知为 NULL',
    model COMMENT '响应模型，缺失为 NULL',
    usage_source COMMENT '响应输入和输出 token 的来源，当前契约为 reported',
    usage_record_count COMMENT '参与汇总的有效响应记录数',
    input_tokens COMMENT '有效统计候选的输入 token 总量之和；无已知贡献保持 NULL，已知零保持 0',
    output_tokens COMMENT '有效统计候选的输出 token 总量之和；无已知贡献保持 NULL，已知零保持 0',
    total_tokens COMMENT '有效统计候选的输入加输出 token 总量之和；全部未知保持 NULL，不包含子项重复相加',
    cached_read_tokens COMMENT '有效统计候选的输入中的缓存读取 token 子项之和；无已知贡献保持 NULL，已知零保持 0',
    cached_write_tokens COMMENT '有效统计候选的输入中的缓存写入 token 子项之和；无已知贡献保持 NULL，已知零保持 0',
    reasoning_tokens COMMENT '有效统计候选的输出中的推理 token 子项之和；无已知贡献保持 NULL，已知零保持 0',
    reported_total_tokens COMMENT '有效统计候选的服务单独上报的总 token 数之和；无已知贡献保持 NULL，已知零保持 0',
    cached_read_known_requests COMMENT '该分组有效统计候选中 输入中的缓存读取 token 子项非 NULL 的请求数',
    cached_write_known_requests COMMENT '该分组有效统计候选中 输入中的缓存写入 token 子项非 NULL 的请求数',
    reasoning_known_requests COMMENT '该分组有效统计候选中 输出中的推理 token 子项非 NULL 的请求数',
    reported_total_known_requests COMMENT '该分组有效统计候选中 服务单独上报的总 token 数非 NULL 的请求数'
)
BUILD DEFERRED
REFRESH AUTO ON MANUAL
COMMENT '月用量嵌套异步物化视图；直接累加已确认日统计'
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
