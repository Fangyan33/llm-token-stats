package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestTokenQuotaManagementAndCheck(t *testing.T) {
	memory := miniredis.RunT(t)
	now := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	memory.SetTime(now)
	if err := memory.Set("rl:tq:v1:{tq}:state", "ready"); err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: memory.Addr()})
	defer client.Close()
	mux := http.NewServeMux()
	RegisterTokenQuota(mux, tokenquota.NewStore(client, "rl:"), "cluster.local")
	apiKeyHash := credentials.HashAPIKey([]byte("key001"))
	path := "/token-quotas/default/service-1/" + apiKeyHash
	call := func(method, path, body, condition string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		if condition == "*" {
			request.Header.Set("If-None-Match", condition)
		} else if condition != "" {
			request.Header.Set("If-Match", condition)
		}
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, request)
		return response
	}
	r := call("PUT", path, `{"periods":[{"max_tokens":0}]}`, "*")
	if r.Code != 201 || r.Header().Get("ETag") != `"1"` {
		t.Fatalf("create: %d %s", r.Code, r.Body)
	}
	if r = call("PUT", path, `{"periods":[{"max_tokens":1}]}`, "*"); r.Code != 412 {
		t.Fatalf("duplicate creation: %d %s", r.Code, r.Body)
	}
	for _, c := range []struct{ user, want string }{{"", q.MissingUser}, {"alice", q.Exhausted}} {
		input, _ := json.Marshal(q.CheckRequest{APIKeyHash: apiKeyHash, UserID: c.user, UpstreamCluster: "outbound|8000||service-1.default.svc.cluster.local", StartedMS: now.UnixMilli()})
		r = call("POST", q.CheckPath, string(input), "")
		var decision q.Decision
		if json.Unmarshal(r.Body.Bytes(), &decision) != nil || r.Code != 200 || decision.Decision != c.want {
			t.Fatalf("check: %d %s", r.Code, r.Body)
		}
	}
	r = call("DELETE", path, "", `"1"`)
	if r.Code != 200 || r.Header().Get("ETag") != `"2"` {
		t.Fatalf("disable: %d %s", r.Code, r.Body)
	}
}
