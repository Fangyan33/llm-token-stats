package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/stretchr/testify/require"
)

func TestConcurrentPoolUsage(t *testing.T) {
	acquire, _, memory := setupTestHandler(t)
	configs := NewConfigHandler(acquire.redisClient)
	setTestConfig(t, acquire.redisClient, "ai/inference", "", 1, true)
	setTestConfig(t, acquire.redisClient, "ai/inference", "known", 1, true)
	// Acquire one independent lease and one fallback lease in the shared pool.
	for range 2 {
		r := serviceRequest(acquire, "POST", "/acquire", `{"upstream_cluster":"outbound|8000||inference.ai.svc.cluster.local","api_key":"known","ttl_ms":30000}`)
		require.Equal(t, 200, r.Code, r.Body.String())
	}
	read := func(key string) map[string]any {
		t.Helper()
		body, _ := json.Marshal(map[string]any{"service": "ai/inference", "port": 8000, "api_key_hash": models.HashAPIKey(key)})
		r := serviceRequest(configs, "POST", "/conn-quota/usage", string(body))
		require.Equal(t, 200, r.Code, r.Body.String())
		var result map[string]any
		require.NoError(t, json.Unmarshal(r.Body.Bytes(), &result))
		return result
	}
	for _, key := range []string{"known", ""} {
		u := read(key)
		require.Equal(t, true, u["active"])
		require.EqualValues(t, 1, u["current_count"])
		require.EqualValues(t, 0, u["remaining"])
	}
	// A rule can stop being active while an existing stream still owns its lease.
	setTestConfig(t, acquire.redisClient, "ai/inference", "known", 1, false)
	u := read("known")
	require.Equal(t, false, u["active"])
	require.EqualValues(t, 1, u["current_count"])
	require.Nil(t, u["max_concurrent"])
	require.Nil(t, u["remaining"])
	// Expired ZSET members must not count, even before acquire cleans them up.
	memory.FastForward(time.Minute)
	memory.SetTime(time.Now().Add(time.Minute))
	require.EqualValues(t, 0, read("known")["current_count"])
	require.NoError(t, acquire.redisClient.DeleteConfig(context.Background(), "ai/inference", 8000, models.HashAPIKey("known")))
	require.Equal(t, false, read("known")["active"])
	for _, path := range []string{"/config", "/configs"} {
		require.Equal(t, http.StatusNotFound, serviceRequest(configs, "PUT", path, `{}`).Code)
	}
	body := `{"service":"ai/inference","port":8000,"api_key":"known"}`
	require.Equal(t, 400, serviceRequest(configs, "POST", "/conn-quota/usage", body).Code)
}
