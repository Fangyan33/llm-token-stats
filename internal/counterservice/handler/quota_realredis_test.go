//go:build integration

package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	counterredis "github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
	quota "github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/stretchr/testify/require"
)

// Run against a dedicated loopback Redis, never a shared deployment. This covers
// real Redis Lua execution in addition to the ordinary miniredis unit tests.
func TestQuotaManagementRealRedis(t *testing.T) {
	addr := os.Getenv("TOKEN_QUOTA_TEST_REDIS_ADDR")
	host, _, err := net.SplitHostPort(addr)
	require.NoError(t, err, "set TOKEN_QUOTA_TEST_REDIS_ADDR to a dedicated loopback Redis")
	require.True(t, net.ParseIP(host).IsLoopback(), "only a dedicated loopback Redis is supported")
	prefix := "quota-api-test-" + strconv.FormatInt(time.Now().UnixNano(), 10) + ":"
	client, err := counterredis.NewClient(counterredis.Config{Addr: addr, KeyPrefix: prefix})
	require.NoError(t, err)
	ctx := context.Background()
	t.Cleanup(func() {
		keys, err := client.Rdb().Keys(ctx, prefix+"*").Result()
		if err == nil && len(keys) > 0 {
			require.NoError(t, client.Rdb().Del(ctx, keys...).Err())
		}
		client.Close()
	})
	store := quota.NewStore(client.Rdb(), prefix)
	stateKey := prefix + "tq:v2:{tq}:state"
	require.NoError(t, client.Rdb().Set(ctx, stateKey, "ready", 0).Err())
	mux := http.NewServeMux()
	conn := NewConfigHandler(client)
	for _, path := range []string{"/conn-quota", "/conn-quotas", "/conn-quota/usage"} {
		mux.Handle(path, conn)
	}
	mux.Handle("/acquire", NewAcquireHandler(client))
	mux.Handle("/release", NewReleaseHandler(client))
	RegisterTokenQuota(mux, store, "cluster.local")
	server := httptest.NewServer(mux)
	defer server.Close()
	httpClient := &http.Client{Timeout: 10 * time.Second}
	call := func(t *testing.T, method, path string, body any, status int) map[string]any {
		t.Helper()
		var input io.Reader
		if body != nil {
			data, err := json.Marshal(body)
			require.NoError(t, err)
			input = bytes.NewReader(data)
		}
		request, err := http.NewRequest(method, server.URL+path, input)
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		response, err := httpClient.Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		raw, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, string(raw))
		require.Empty(t, response.Header.Get("ETag"))
		var result map[string]any
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.UseNumber()
		require.NoError(t, decoder.Decode(&result), string(raw))
		return result
	}
	service, key := "default/vllm-mock", "quota-component-key"
	hash, shared := credentials.HashAPIKey([]byte(key)), credentials.HashAPIKey(nil)
	identity := map[string]any{"service": service, "api_key_hash": hash}
	tokenBody := func(enabled bool, limit int64) map[string]any {
		return map[string]any{"service": service, "api_key_hash": hash, "enabled": enabled, "periods": []q.Period{{MaxTokens: limit}}}
	}
	usage := func(t *testing.T, user string) map[string]any {
		return call(t, "POST", "/token-quota/usage", map[string]any{"service": service, "api_key_hash": hash, "user_id": user}, 200)
	}
	settle := func(t *testing.T, id, user string, started, input int64) string {
		t.Helper()
		result, err := store.Settle(ctx, quota.Submission{ID: id, StartedMS: started, Charge: q.Charge{Service: service, APIKeyHash: hash, UserID: user, Input: input, Resolution: "pending_rule"}})
		require.NoError(t, err)
		return result
	}
	now := time.Now().UnixMilli()
	t.Run("ConcurrentPoolUsage", func(t *testing.T) {
		for _, digest := range []string{shared, hash} {
			call(t, "PUT", "/conn-quota", map[string]any{"service": service, "port": 8000, "api_key_hash": digest, "enabled": true, "periods": []map[string]int{{"max_concurrent": 1}}}, 200)
		}
		leases := []string{}
		for range 2 {
			response := call(t, "POST", "/acquire", map[string]any{"upstream_cluster": "outbound|8000||vllm-mock.default.svc.cluster.local", "api_key": key, "ttl_ms": 120000}, 200)
			leases = append(leases, response["lease_id"].(string))
		}
		for _, digest := range []string{hash, shared} {
			response := call(t, "POST", "/conn-quota/usage", map[string]any{"service": service, "port": 8000, "api_key_hash": digest}, 200)
			require.Equal(t, true, response["active"])
			require.Equal(t, json.Number("1"), response["current_count"])
			require.Equal(t, json.Number("0"), response["remaining"])
		}
		call(t, "PUT", "/conn-quota", map[string]any{"service": service, "port": 8000, "api_key_hash": hash, "enabled": false, "periods": []map[string]int{{"max_concurrent": 1}}}, 200)
		response := call(t, "POST", "/conn-quota/usage", map[string]any{"service": service, "port": 8000, "api_key_hash": hash}, 200)
		require.Equal(t, false, response["active"])
		require.Equal(t, json.Number("1"), response["current_count"])
		require.Nil(t, response["max_concurrent"])
		for _, lease := range leases {
			call(t, "POST", "/release", map[string]string{"lease_id": lease}, 200)
		}
		call(t, "GET", "/conn-quotas?cursor=0&limit=100", nil, 200)
	})
	t.Run("ResetLateSettlementAndLatestRule", func(t *testing.T) {
		call(t, "PUT", "/token-quota", tokenBody(true, 50), 200)
		query := "/token-quota?" + url.Values{"service": {service}, "api_key_hash": {hash}}.Encode()
		require.NotContains(t, call(t, "GET", query, nil, 200), "revision")
		require.Equal(t, "applied", settle(t, "original", "alice", now, 10))
		require.Equal(t, "already_applied", settle(t, "original", "alice", now, 10))
		require.Equal(t, "applied", settle(t, "bob", "bob", now, 5))
		require.Equal(t, "applied", settle(t, "yesterday", "alice", now-86400000, 7))
		call(t, "POST", "/token-quota/reset", map[string]any{"service": service, "api_key_hash": hash, "user_id": "alice"}, 200)
		require.Equal(t, json.Number("0"), usage(t, "alice")["used_tokens"])
		require.Equal(t, json.Number("5"), usage(t, "bob")["used_tokens"])
		prior, err := store.Usage(ctx, service, hash, "alice", now-86400000, true)
		require.NoError(t, err)
		require.Zero(t, prior.Used)
		require.Equal(t, "already_applied", settle(t, "original", "alice", now, 10))
		require.Equal(t, "applied", settle(t, "late", "alice", now-1000, 9))
		call(t, "PUT", "/token-quota", tokenBody(true, 8), 200)
		require.Equal(t, json.Number("9"), usage(t, "alice")["used_tokens"])
		for _, port := range []string{"8000", "9000"} {
			response := call(t, "POST", q.CheckPath, q.CheckRequest{APIKeyHash: hash, UserID: "alice", UpstreamCluster: "outbound|" + port + "||vllm-mock.default.svc.cluster.local", StartedMS: now}, 200)
			require.Equal(t, q.Exhausted, response["decision"])
		}
		call(t, "PUT", "/token-quota", tokenBody(false, 8), 200)
		require.Equal(t, map[string]any{"matched": false}, usage(t, "alice"))
		require.Equal(t, "no_rule", settle(t, "disabled", "alice", now, 3))
		call(t, "PUT", "/token-quota", tokenBody(true, 8), 200)
		require.Equal(t, json.Number("9"), usage(t, "alice")["used_tokens"])
		call(t, "POST", "/token-quota/reset", identity, 200)
		require.Equal(t, json.Number("0"), usage(t, "alice")["used_tokens"])
		require.Equal(t, json.Number("0"), usage(t, "bob")["used_tokens"])
		call(t, "DELETE", query, nil, 200)
		call(t, "GET", query, nil, 404)
		call(t, "PUT", "/token-quota", tokenBody(true, 50), 200)
		require.Equal(t, json.Number("0"), usage(t, "alice")["used_tokens"])
		require.Equal(t, "already_applied", settle(t, "original", "alice", now, 10))
		require.Equal(t, "applied", settle(t, "after-recreate", "alice", now-1000, 2))
		require.Equal(t, json.Number("2"), usage(t, "alice")["used_tokens"])
	})
	t.Run("IntegerBoundsValidationAndUnavailable", func(t *testing.T) {
		call(t, "PUT", "/token-quota", tokenBody(true, math.MaxInt64), 200)
		require.Equal(t, "applied", settle(t, "large", "large-user", now, 9007199254740993))
		require.Equal(t, json.Number("9007199254740993"), usage(t, "large-user")["used_tokens"])
		require.Equal(t, "invalid_or_overflow", settle(t, "overflow", "large-user", now, math.MaxInt64))
		require.Equal(t, json.Number("9007199254740993"), usage(t, "large-user")["used_tokens"])
		for _, digest := range []string{"", shared} {
			body := tokenBody(true, 10)
			body["api_key_hash"] = digest
			require.Equal(t, "api_key_hash must identify a non-empty API key", call(t, "PUT", "/token-quota", body, 400)["error"])
		}
		body := tokenBody(true, 10)
		body["port"] = 8000
		call(t, "PUT", "/token-quota", body, 400)
		page := call(t, "GET", "/token-quotas?cursor=0&limit=100", nil, 200)
		require.Contains(t, page, "configs")
		require.Contains(t, page, "cursor")
		require.NoError(t, client.Rdb().Set(ctx, stateKey, "rebuilding", 0).Err())
		call(t, "POST", q.CheckPath, q.CheckRequest{APIKeyHash: hash, UserID: "alice", UpstreamCluster: "outbound|8000||vllm-mock.default.svc.cluster.local", StartedMS: now}, 503)
		require.NoError(t, client.Rdb().Set(ctx, stateKey, "ready", 0).Err())
		require.Equal(t, json.Number("2"), usage(t, "alice")["used_tokens"])
	})
}
