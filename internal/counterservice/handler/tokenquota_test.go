package handler

import (
	"context"
	"encoding/json"
	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/observation"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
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

func TestTokenQuotaServiceLookup(t *testing.T) {
	t.Setenv("TEST_SERVICE_TOKEN", "synthetic")
	var calls atomic.Int32
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var in map[string]string
		if json.NewDecoder(r.Body).Decode(&in) != nil || in["request_host"] != "model.test" || in["cluster_name"] != "cluster" || in["deployment_environment"] != "dev" {
			w.WriteHeader(503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"responseCode":"000000","responseMsg":"ok","success":true,"data":{"service_id":"id","service_name":"single","provider_id":"p","provider_name":"name"}}`))
	}))
	defer directory.Close()
	lookup, err := observation.TokenServiceLookup(config.Observer{ClusterName: "cluster", DeploymentEnvironment: "dev", ServiceLookup: config.Lookup{URI: directory.URL, CredentialEnv: "TEST_SERVICE_TOKEN"}})
	require.NoError(t, err)
	memory := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: memory.Addr()})
	defer client.Close()
	store := tokenquota.NewStore(client, "test:")
	mux := http.NewServeMux()
	RegisterTokenQuotaWithLookup(mux, store, "cluster.local", lookup)
	hash := credentials.HashAPIKey([]byte("test"))
	for _, key := range []string{"single", "ai/original"} {
		require.NoError(t, store.Write(t.Context(), q.Rule{Service: key, APIKeyHash: hash, Enabled: true, Periods: []q.Period{{MaxTokens: 0}}}))
	}
	for _, host := range []string{"model.test", "model.test", "failed.test", ""} {
		raw, _ := json.Marshal(q.CheckRequest{RequestHost: host, APIKeyHash: hash, UserID: "alice", UpstreamCluster: "outbound|8080||original.ai.svc.cluster.local", StartedMS: time.Now().UnixMilli()})
		r := httptest.NewRequest("POST", q.CheckPath, strings.NewReader(string(raw)))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		require.Equal(t, 200, w.Code)
		var decision q.Decision
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &decision))
		if host == "model.test" {
			require.Equal(t, q.Exhausted, decision.Decision)
		} else {
			require.Equal(t, q.Allow, decision.Decision)
		}
	}
	require.Equal(t, int32(2), calls.Load())
}
