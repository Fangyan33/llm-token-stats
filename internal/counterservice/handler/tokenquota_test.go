package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestTokenQuotaManagementAndCheck(t *testing.T) {
	memory := miniredis.RunT(t)
	now := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	memory.SetTime(now)
	require.NoError(t, memory.Set("rl:tq:v2:{tq}:state", "ready"))
	client := redis.NewClient(&redis.Options{Addr: memory.Addr()})
	defer client.Close()
	store := tokenquota.NewStore(client, "rl:")
	mux := http.NewServeMux()
	RegisterTokenQuota(mux, store, "cluster.local")
	hash := credentials.HashAPIKey([]byte("key001"))
	path := "/token-quota?" + url.Values{"service": {"default/service-1"}, "api_key_hash": {hash}}.Encode()
	call := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		return w
	}
	payload := `{"service":"default/service-1","api_key_hash":"` + hash + `","enabled":true,"periods":[{"max_tokens":0}]}`
	for range 2 {
		r := call("PUT", "/token-quota", payload)
		require.Equal(t, 200, r.Code, r.Body.String())
		require.JSONEq(t, `{"status":"ok"}`, r.Body.String())
		require.Empty(t, r.Header().Get("ETag"))
	}
	for _, tc := range []struct{ user, want string }{{"", q.MissingUser}, {"alice", q.Exhausted}} {
		input, _ := json.Marshal(q.CheckRequest{APIKeyHash: hash, UserID: tc.user, UpstreamCluster: "outbound|8000||service-1.default.svc.cluster.local", StartedMS: now.UnixMilli()})
		r := call("POST", q.CheckPath, string(input))
		var decision q.Decision
		require.Equal(t, 200, r.Code, r.Body.String())
		require.NoError(t, json.Unmarshal(r.Body.Bytes(), &decision))
		require.Equal(t, tc.want, decision.Decision)
	}
	r := call("GET", path, "")
	require.Equal(t, 200, r.Code, r.Body.String())
	require.NotContains(t, r.Body.String(), "revision")
	require.NotContains(t, r.Body.String(), "effective_at_ms")
	r = call("GET", "/token-quotas?cursor=0&limit=1", "")
	require.Equal(t, 200, r.Code)
	var page map[string]any
	require.NoError(t, json.Unmarshal(r.Body.Bytes(), &page))
	require.Contains(t, page, "configs")
	require.Contains(t, page, "cursor")
	require.NotContains(t, page, "items")
	usage := `{"service":"default/service-1","api_key_hash":"` + hash + `","user_id":"alice"}`
	submission := tokenquota.Submission{ID: "test", StartedMS: now.UnixMilli(), Charge: q.Charge{Service: "default/service-1", APIKeyHash: hash, UserID: "alice", Input: 7, Resolution: "pending_rule"}}
	_, err := store.Settle(context.Background(), submission)
	require.NoError(t, err)
	r = call("POST", "/token-quota/usage", usage)
	require.Equal(t, 200, r.Code)
	require.Contains(t, r.Body.String(), `"used_tokens":7`)
	for _, body := range []string{usage, strings.Replace(usage, `,"user_id":"alice"`, "", 1)} {
		r = call("POST", "/token-quota/reset", body)
		require.Equal(t, 200, r.Code, r.Body.String())
	}
	r = call("POST", "/token-quota/usage", usage)
	require.Contains(t, r.Body.String(), `"used_tokens":0`)
	for _, invalid := range []string{
		strings.Replace(payload, hash, "", 1), strings.Replace(payload, hash, credentials.HashAPIKey(nil), 1),
		strings.Replace(payload, `"api_key_hash"`, `"api_key"`, 1), strings.Replace(payload, `"enabled":true,`, "", 1),
		strings.Replace(payload, `"enabled":true`, `"enabled":null`, 1), strings.Replace(payload, `"max_tokens":0`, `"max_tokens":null`, 1),
		strings.Replace(payload, `"max_tokens":0`, `"max_tokens":1.5`, 1), strings.Replace(payload, `"max_tokens":0`, `"start":"09:00","max_tokens":1`, 1),
		strings.Replace(payload, `"max_tokens":0`, `"max_tokens":0,"max_tokens":1`, 1), strings.Replace(payload, `"enabled":true`, `"port":8000,"enabled":true`, 1),
	} {
		r = call("PUT", "/token-quota", invalid)
		require.Equal(t, 400, r.Code, invalid+" "+r.Body.String())
	}
	r = call("POST", "/token-quota/reset", strings.Replace(usage, `"alice"`, `null`, 1))
	require.Equal(t, 400, r.Code)
	for _, old := range []string{"/token-quotas/default/service-1/" + hash, "/token-quotas/default/service-1/" + hash + "/usage"} {
		require.Equal(t, 404, call("PUT", old, payload).Code)
	}
	r = call("DELETE", path, "")
	require.Equal(t, 200, r.Code)
	require.JSONEq(t, `{"status":"deleted"}`, r.Body.String())
	require.Equal(t, 404, call("GET", path, "").Code)
	require.Equal(t, 404, call("POST", "/token-quota/reset", usage).Code)
}
