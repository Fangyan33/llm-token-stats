SET time_zone = 'Asia/Shanghai';

-- 过去七个完整自然日。先核对 REQ_HOUR 的覆盖，缺失或失败的日期不能按零处理。
SELECT period_start, status, JSON_EXTRACT_STRING(record_json, '$.coverage_end') AS coverage_end
FROM metering.summary_mv_refresh_state
WHERE period_type = 'REQ_HOUR'
  AND period_start >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
  AND period_start < CURRENT_DATE()
ORDER BY period_start;

-- 每小时各 HTTP 错误码的请求数。按需添加集群、服务和归属 ID 过滤条件。
SELECT request_hour, http_status, SUM(request_count) AS error_count
FROM metering.request_hourly
WHERE request_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
  AND request_date < CURRENT_DATE()
  AND http_status BETWEEN 400 AND 599
GROUP BY request_hour, http_status
ORDER BY request_hour, http_status;
