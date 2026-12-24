-- Internal examples only. Bind authenticated customer IDs in a future query API.
SET time_zone = 'Asia/Shanghai';
-- request_date/request_month are Beijing business dates; Unix milliseconds stay unchanged.
-- Completed Beijing hours only. Check HOUR coverage before interpreting absent rows.
SELECT request_hour, cluster_name, deployment_environment, model,
       SUM(usage_record_count) AS usage_record_count, SUM(total_tokens) AS total_tokens
FROM metering.usage_hourly
WHERE request_date = CURRENT_DATE()
GROUP BY request_hour, cluster_name, deployment_environment, model
ORDER BY request_hour;

-- Provider totals, including unknown customers; current day is never included.
SELECT request_date, cluster_name, deployment_environment, provider_id,
       SUM(usage_record_count) AS usage_record_count, SUM(total_tokens) AS total_tokens
FROM metering.usage_daily_mv
WHERE provider_id IS NOT NULL AND request_date < CURRENT_DATE()
  AND request_date >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), 'month'), INTERVAL 12 MONTH)
GROUP BY request_date, cluster_name, deployment_environment, provider_id;
-- API Key monthly totals exclude unknown customer/key attribution.
SELECT request_month, cluster_name, deployment_environment, customer_id, api_key_id,
       SUM(usage_record_count) AS usage_record_count, SUM(total_tokens) AS total_tokens
FROM metering.usage_monthly_mv
WHERE customer_id IS NOT NULL AND api_key_id IS NOT NULL
  AND request_month >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), 'month'), INTERVAL 12 MONTH)
GROUP BY request_month, cluster_name, deployment_environment, customer_id, api_key_id;
-- Check period status alongside results. RUNNING/GAP are not confirmed zero.

-- User daily totals. Unknown users still contribute to provider/customer totals above.
SELECT request_date, cluster_name, deployment_environment, customer_id, user_id,
       SUM(usage_record_count) AS usage_record_count, SUM(total_tokens) AS total_tokens
FROM metering.usage_daily_mv
WHERE user_id IS NOT NULL AND request_date < CURRENT_DATE()
GROUP BY request_date, cluster_name, deployment_environment, customer_id, user_id;
