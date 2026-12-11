#!/usr/bin/env bash
set -euo pipefail

# 在可访问 Kubernetes Service DNS 的集群内环境执行；依赖 bash、curl、sha256sum。
# 固定测试参数：default/vllm-mock:80、Bearer key001、user-id: alice。
BASE_URL="${BASE_URL:-http://rate-limiter-counter-service.metering.svc.cluster.local:8080}"
API_KEY='key001'
API_KEY_HASH=$(printf '%s' "$API_KEY" | sha256sum)
API_KEY_HASH=${API_KEY_HASH%% *}
TOKEN_RULE="$BASE_URL/token-quota"
SHARED_KEY_HASH=$(printf '%s' '' | sha256sum)
SHARED_KEY_HASH=${SHARED_KEY_HASH%% *}

# HTTP 错误时显示响应体并退出；不自动重试管理写入。
curl_args=(--fail-with-body --silent --show-error --connect-timeout 5 --max-time 15)

printf '\n创建 Token 配额：每个用户每天 1000000 tokens（北京时间）。\n'
# 完整替换同一 Service 和密钥摘要的规则。
curl "${curl_args[@]}" --request PUT "$TOKEN_RULE" \
  --header 'Content-Type: application/json' \
  --data-binary @- <<JSON
{"service":"default/vllm-mock","api_key_hash":"$API_KEY_HASH","enabled":true,"periods":[{"max_tokens":1000000}]}
JSON

printf '\n设置共享并发池：全天 10 个槽。\n'
# 并发接口为整体替换；重复执行会覆盖同一 service + port + api_key_hash 的规则。
curl "${curl_args[@]}" --request PUT "$BASE_URL/conn-quota" \
  --header 'Content-Type: application/json' \
  --data-binary @- <<JSON
{
  "service": "default/vllm-mock",
  "port": 80,
  "api_key_hash": "$SHARED_KEY_HASH",
  "enabled": true,
  "max_concurrent": 10
}
JSON

printf '\n设置 key001 独立并发池：全天 2 个槽。\n'
curl "${curl_args[@]}" --request PUT "$BASE_URL/conn-quota" \
  --header 'Content-Type: application/json' \
  --data-binary @- <<JSON
{
  "service": "default/vllm-mock",
  "port": 80,
  "api_key_hash": "$API_KEY_HASH",
  "enabled": true,
  "max_concurrent": 2
}
JSON

printf '\n查询 Token 规则：\n'
curl "${curl_args[@]}" --get "$TOKEN_RULE" \
  --data-urlencode 'service=default/vllm-mock' \
  --data-urlencode "api_key_hash=$API_KEY_HASH"

printf '\n查询 alice 当期 Token 用量：\n'
curl "${curl_args[@]}" --request POST "$TOKEN_RULE/usage" \
  --header 'Content-Type: application/json' \
  --data-binary "{\"service\":\"default/vllm-mock\",\"api_key_hash\":\"$API_KEY_HASH\",\"user_id\":\"alice\"}"

printf '\n查询 key001 独立并发规则：\n'
curl "${curl_args[@]}" --get "$BASE_URL/conn-quota" \
  --data-urlencode 'service=default/vllm-mock' \
  --data-urlencode 'port=80' \
  --data-urlencode "api_key_hash=$API_KEY_HASH"
printf '\n完成。业务请求使用 Authorization: Bearer key001 和 user-id: alice。\n'

# 分别查询共享池和独立池的当前槽位占用。
for pool_hash in "$SHARED_KEY_HASH" "$API_KEY_HASH"; do
  curl "${curl_args[@]}" --request POST "$BASE_URL/conn-quota/usage" \
    --header 'Content-Type: application/json' \
    --data-binary "{\"service\":\"default/vllm-mock\",\"port\":80,\"api_key_hash\":\"$pool_hash\"}"
  printf '\n'
done
