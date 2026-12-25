SET time_zone = 'Asia/Shanghai';

-- 今天各小时的有效用量。去掉 request_hour 分组即可查询当天累计值。
SELECT request_hour, SUM(usage_record_count) AS usage_record_count,
       SUM(input_tokens) AS input_tokens, SUM(output_tokens) AS output_tokens,
       SUM(total_tokens) AS total_tokens
FROM metering.usage_hourly_all
WHERE request_date = CURRENT_DATE()
GROUP BY request_hour
ORDER BY request_hour;

-- 今天各小时的 HTTP 错误码分布。
SELECT request_hour, http_status, SUM(request_count) AS error_count
FROM metering.request_hourly_all
WHERE request_date = CURRENT_DATE() AND http_status BETWEEN 400 AND 599
GROUP BY request_hour, http_status
ORDER BY request_hour, http_status;

-- 仅查看尚未发布的小时，两个视图分别使用各自的刷新进度。
SELECT request_hour, SUM(total_tokens) AS total_tokens
FROM metering.usage_hourly_realtime
GROUP BY request_hour ORDER BY request_hour;

SELECT request_hour, SUM(request_count) AS request_count
FROM metering.request_hourly_realtime
GROUP BY request_hour ORDER BY request_hour;
