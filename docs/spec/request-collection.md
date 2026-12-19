# 请求头、请求正文与输入 token 估算

默认情况下，Wasm 不读取或传输请求正文。开启 `request_body_capture_enabled` 后，Observer 只对完整、合法的请求正文估算输入 token 数。

估算结果只写入 `request_started` 事件的 `usage.input_tokens`，成功时来源标为 `estimated`。在 Kafka 模式下，Consumer 将事件写入 Doris 的 `events_raw` 表，可通过 `event_details` 视图查询。

具体流程见[实现计划](plan/request-collection.md)。

响应事件 `usage_observed` 只记录模型服务上报的用量，来源限于 `reported/unknown`。上游未返回用量时保留 `null/unknown`，请求估算不能用来补缺。`requests`、`usage_effective`、日/月汇总和 TPOT 均使用响应事件的数据。

Observer 解析同一份请求 JSON 时还会提取 request_model。该字段只写入开始事件，关闭采集或无法取得模型时为 null。

## 配置与额度

```yaml
# Wasm 配置片段，默认 false
request_body_capture_enabled: true

# Observer 配置片段
observer:
  request_body_max_bytes: 33554432
  request_tokenizer_workers: 0
  request_tokenizer_queue_requests: 200
  request_tokenizer_queue_bytes: 536870912
```

| Observer 字段 | 默认值 | 范围/含义 |
| --- | --- | --- |
| request_body_max_bytes | 33554432 | 1–134217728 字节；超过限制停止本次输入计数，业务正文仍透传 |
| request_tokenizer_workers | 0 | 0 自动取 max(1, GOMAXPROCS−1)；显式 1–1024；每实例执行任务数 |
| request_tokenizer_queue_requests | 200 | 1–65536；每实例等待任务数，不是活跃业务/SSE 数 |
| request_tokenizer_queue_bytes | 536870912 | 1–34359738368 字节；等待任务正文及分片开销 |

注入与采集相互独立，双开时采集原正文。注入的暂停与改写规则见[采集规格](gateway-collection.md)。

采集逻辑仅在取得额度后按单片最多 16 KiB 读取并旁路发送；不解析、校验 JSON，不完整缓冲、改写或暂停业务。请求方向使用独立序号、偏移和 EOS。请求体最多占 Pod 传输字节与条数额度的四分之一，并同时计入总额度；额度不足只停止请求输入采集，响应观察继续。

共享传输故障仍可能影响同通道的响应观察，业务按 fail-open 路径透传。

Observer 为请求处理设置独立有界资源。等待条数或字节数先达到上限时，本次输入计数为未知。逻辑额度不能代替网关 RSS 对照验收。

200 项队列用于吸收突发，不是 200 QPS 的吞吐承诺。持续能力取决于文本、Worker、CPU 和 Observer 分流；扩大队列不能提高分词持续吞吐。

## 事件内容与顺序

关闭采集时，请求事件保持 `usage=null`、`usage_status=not_applicable`。开启且成功时，请求事件带完整六项 usage 对象，仅 input_tokens 有值，其余为 `null/unknown`；usage_status 为 partial，usage_eligible 始终为 false。合法空文本记录为 `0/estimated`。

例如请求 model 为 requested-model、输入估算为 123 时：

```json
{
  "event_type": "request_started",
  "request_model": "requested-model",
  "usage_status": "partial",
  "usage_eligible": false,
  "usage": {
    "input_tokens": {"value": 123, "source": "estimated"},
    "output_tokens": {"value": null, "source": "unknown"},
    "cached_read_tokens": {"value": null, "source": "unknown"},
    "cached_write_tokens": {"value": null, "source": "unknown"},
    "reasoning_tokens": {"value": null, "source": "unknown"},
    "reported_total_tokens": {"value": null, "source": "unknown"}
  }
}
```

这只是字段片段，完整固定字段集见 [Kafka 事件契约](../kafka-event-integration-guide.md)。开启后正文缺失、非法 JSON、不完整、压缩编码、超限或计数资源不足时，input_tokens 为 `null/unknown`，usage_status 为 unknown；不产生虚构的 0。

固定失败原因只计入 Observer 指标，不追加使响应统计失效的异常码。

归属快照按原有超时冻结，响应解析和 ACK 不等待分词。请求事件等待归属与计数结果后只发送一次，不先发送 null 再覆盖同一 `:start` ID。分词较慢时，`:usage` 可以先于 `:start` 入库；两者通过 observation_id 关联，Consumer 和查询不得依赖事件到达顺序。

request_started_at_ms 始终是原始请求头时间，event_created_at_ms 为事件准备发送时间。

## 请求模型

Wasm 与内部传输协议不变。已开启 request_body_capture_enabled 时，Observer 复用现有的完整 JSON 校验及顶层字段扫描提取 model，保存到 request_started.request_model。

Consumer 原样写入已有 request_model 类型化列和 event_json，event_details 可直接查询；响应事件的 request_model 仍为 null，response_model 来自上游响应。

该字段仅记录客户端请求的模型标识，不切换固定的分词编码，也不用于推断实际执行模型。仅保存非空白、无控制字符、合法 UTF-8 的字符串，最多 1024 字节。缺失、类型错误、超长或非法 model 只将该字段置 null，不影响输入计数或响应用量。

JSON 完整合法且 model 有效时，即使 messages 不支持计数，仍可保存 model，同时输入 token 保持 null/unknown。正文不完整、非法 JSON、超限、队列或执行额度不足时，不尝试从前缀猜测 model。

新增处理只在 Observer 进行，不增加网关请求体读取、复制或旁路传输。

## 计数口径

固定 `o200k_base / text_tools_v1`。各消息字符串 content、数组中的 text 块分别计数；消息内 tool_calls/function_call、顶层 tools/functions 按键排序、保留数组顺序的紧凑 JSON 分别计数后求和。

JSON 数字保留原字面形式，字符串使用 Go JSON 转义并关闭 HTML 转义。传输片段不是分词边界。

不计算 role/name 等额外字段，不加聊天模板补偿，不计算图片、音频、视频本身；特殊 token 字面量按普通文本处理。仅完整合法 UTF-8 JSON、非空 messages 数组且包含有效计数项时产生数值。

因此这是通用文本与工具估算，与 vLLM/SGLang 的模型 tokenizer、聊天模板产生的准确 prompt_tokens 可能不同。

Kafka 和 Doris 仅保留依配置提取的请求字段，日志不记录正文或字段值。

## 查询与兼容性

```sql
SELECT observation_id, request_model, input_tokens, input_tokens_source, usage_status
FROM metering.event_details
WHERE event_type = 'request_started'
  AND observation_id = '<observation_id>';
```

输入估算沿用现有 token 列，事件 `schema_version` 保持 1。旧 Consumer 会拒绝带估算的请求事件。升级及实测入口见[读写升级与验证](plan/request-collection.md#读写升级)。

## 按字段采集请求正文

开启 Wasm 的 `request_body_capture_enabled` 后，可在 Observer JSON 配置的 `observer` 下指定要保存的字段：

```json
{
  "observer": {
    "request_body_selectors": [
      {"alias": "tenant", "path": "/metadata/tenant"},
      {"alias": "first_role", "path": "/messages/0/role"},
      {"alias": "options", "path": "/options"}
    ],
    "request_body_value_max_bytes": 1024
  }
}
```

- `request_body_selectors` 默认为空，最多 64 项。别名必须唯一，可使用 1–128 个 ASCII 字母、数字、下划线、点或连字符。路径使用 JSON Pointer，最长 1024 字节、64 层。数组下标从 0 开始，`~1` 匹配键名中的斜杠，`~0` 匹配波浪号。只配置适合持久化的字段。选择对象或数组时，其子字段也会保存，配置前应排除凭据和其他敏感内容。
- 字符串解码后保存，数字保留原文，布尔值保存为 `true` 或 `false`，对象和数组保存为紧凑 JSON 文本。跳过缺失字段和 `null`。字段提取与输入 token 估算结果独立。
- `request_body_value_max_bytes` 默认 1024，范围 1–32768。截断保留完整的 UTF-8 字符。对象或数组截断后的值可能是 JSON 片段。整条事件仍受 32 KiB 上限约束，按配置顺序放入字段并计入 JSON 转义开销。空间用尽时截断当前值，省略剩余字段。
- `request_body` 仅在 `request_started` 存在选中值时写入，Kafka 消费和 Observer 直写均在 Doris 保存为 `MAP<STRING, STRING>`。未采集的事件和历史行在 Doris 中显示为 `NULL`。

```sql
SELECT observation_id, request_body['tenant'] AS tenant, request_body['options'] AS options
FROM metering.event_details
WHERE event_type = 'request_started'
  AND request_body['tenant'] = 'team-a';
```

关闭选择器可将 `request_body_selectors` 恢复为空列表，已入库字段仍可查询。日、月汇总沿用现有口径。

## 请求头与用户用量查询

```json
{
  "user_id_header": ["user-id", "x-user-id", "x-account-id"],
  "extra_request_headers": ["x-team-id", "x-channel"]
}
```

将以上字段加入 Wasm 配置，沿用现有 EnvoyFilter 配置发布方式。配置在新请求开始时生效；一次观察的开始事件和结果事件保持同一请求头快照。

快照在请求头回调中冻结。白名单包含 `content-length` 时，可保存网关可见的请求长度。插件不修改业务请求头和正文。

`user_id_header` 是有序的“或”列表，最多 8 项；依次选择第一个有效、能放入元数据预算的值。缺失、空白、非法、超过 512 UTF-8 字节或多个同名头的候选跳过，继续读取下一项。全部未命中保存 `NULL`。

省略配置默认 `["user-id"]`，空数组关闭提取，显式 `null` 无效。用户 ID 按客户端原值保存，不参与鉴权，不代替客户/API Key 归属或内部 `observation_id`。

`user_agent` 固定读取标准 `User-Agent`，最多 2048 UTF-8 字节，缺失或无效保存 `NULL`。扩展列表最多 16 项，每个值最多 1024 UTF-8 字节；key 为小写 HTTP 头名，同名多个值按 Envoy 合并为字符串，不拆分逗号。

未配置、未命中或无效的 key 不写入，空集合保存 `{}`。头名最长 128 字节，配置大小写不敏感且拒绝重复。所有字符串必须为有效 UTF-8，不接受 CR、LF、NUL 等控制字符，允许水平制表符。

三个字段规范 JSON 总计最多 4096 字节，并服从既有 6144 字节 Start 帧预算。依次优先保留用户 ID、User-Agent、扩展列表中的字段；超限只跳过完整字段，原始值不截断。

Authorization、Proxy-Authorization、Cookie、Set-Cookie、x-api-key、api-key、x-remote-data 不允许配置为采集头。自定义白名单也不应包含其它凭据。诊断不记录头值。

数据库字段为 `user_id VARCHAR(512) NULL`、`user_agent VARCHAR(2048) NULL`、`request_headers MAP<STRING, STRING> NOT NULL`。

`event_details`、`requests`、`request_statistics`、`usage_effective` 同步提供这些字段。事件规范编码按 Map key 排序，重排 key 不改变内容摘要。

用户 ID 纳入请求快照一致性校验，不一致的同一观察按现有冲突规则隔离。

```sql
-- 请求明细：按用户及扩展 key 筛选；每个 observation_id 对应一次观察。
SELECT observation_id, user_id, user_agent, request_headers['x-channel'] AS channel
FROM metering.requests
WHERE user_id = 'user-123'
  AND request_headers['x-team-id'] = 'team-a';

-- 已结束日期的用户用量；根据实际报表范围增加客户、服务等过滤。
SELECT request_date, cluster_name, deployment_environment, customer_id, user_id,
       SUM(usage_record_count) AS usage_record_count, SUM(total_tokens) AS total_tokens
FROM metering.usage_daily_mv
WHERE user_id = 'user-123'
GROUP BY request_date, cluster_name, deployment_environment, customer_id, user_id;
```

日/月物化视图包含 `user_id` 维度。统计资格、未知用户分组和刷新覆盖范围见[日/月用量规格](daily-monthly-summary-design.md)。
