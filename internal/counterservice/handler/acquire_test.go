package handler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
	"github.com/alicebob/miniredis/v2"
)

func setupTestHandler(t *testing.T) (*AcquireHandler, *ReleaseHandler, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	client, err := redis.NewClient(redis.Config{
		Addr:      mr.Addr(),
		KeyPrefix: "rl:",
	})
	if err != nil {
		t.Fatalf("failed to create redis client: %v", err)
	}
	t.Cleanup(func() { client.Close() })

	acquireHandler := NewAcquireHandler(client)
	releaseHandler := NewReleaseHandler(client)
	return acquireHandler, releaseHandler, mr
}

func setTestConfig(t *testing.T, client *redis.Client, service, apiKey string, limit int, enabled bool) {
	t.Helper()
	if apiKey != "" {
		shared, err := client.GetConfig(context.Background(), service, 8000, models.HashAPIKey(""))
		if err != nil {
			t.Fatal(err)
		}
		if shared == nil {
			setTestConfig(t, client, service, "", 1, false)
		}
	}
	if err := client.SetConfig(context.Background(), models.RateLimitConfig{
		Port: 8000, Service: service, APIKeyHash: models.HashAPIKey(apiKey), MaxConcurrent: limit, Enabled: enabled,
	}); err != nil {
		t.Fatal(err)
	}
}

func testConfigKey(service, apiKey string) string {
	sum := sha256.Sum256([]byte(apiKey))
	return "rl:conn:v2:service:config:" + service + ":8000:" + hex.EncodeToString(sum[:])
}

func TestAcquireHandler_Success(t *testing.T) {
	handler, _, _ := setupTestHandler(t)

	setTestConfig(t, handler.redisClient, "ai/inference", "test-key", 5, true)

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "test-key",
		"ttl_ms":           30000,
	}
	body, _ := json.Marshal(reqBody)

	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	var resp map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}

	if allowed, ok := resp["allowed"].(bool); !ok || !allowed {
		t.Error("expected allowed=true")
	}

	if leaseID, ok := resp["lease_id"].(string); !ok || leaseID == "" {
		t.Error("expected non-empty lease_id")
	}
}

func TestAcquireHandler_LimitReached(t *testing.T) {
	handler, _, _ := setupTestHandler(t)

	setTestConfig(t, handler.redisClient, "ai/inference", "test-key", 2, true)

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "test-key",
		"ttl_ms":           30000,
	}

	// Acquire twice to reach limit
	for i := 0; i < 2; i++ {
		body, _ := json.Marshal(reqBody)
		req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("acquire %d failed with status %d", i+1, w.Code)
		}
	}

	// Third acquire should be denied
	body, _ := json.Marshal(reqBody)
	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", w.Code)
	}

	var resp map[string]interface{}
	json.NewDecoder(w.Body).Decode(&resp)

	if allowed, ok := resp["allowed"].(bool); !ok || allowed {
		t.Error("expected allowed=false when limit reached")
	}

	if reason, ok := resp["reason"].(string); !ok || reason != "limit_exceeded" {
		t.Errorf("expected reason=limit_exceeded, got %#v", resp["reason"])
	}

	if leaseID, ok := resp["lease_id"].(string); ok && leaseID != "" {
		t.Error("expected empty lease_id when denied")
	}
}

func TestAcquireHandler_ConfigMiss(t *testing.T) {
	handler, _, _ := setupTestHandler(t)

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "missing-config-key",
		"ttl_ms":           30000,
	}
	body, _ := json.Marshal(reqBody)

	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", w.Code)
	}

	var resp map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp["allowed"] != true || resp["lease_id"] != nil || resp["reason"] != nil {
		t.Fatalf("expected unmetered success, got %#v", resp)
	}
}

func TestAcquireHandler_DisabledConfig(t *testing.T) {
	handler, _, _ := setupTestHandler(t)

	setTestConfig(t, handler.redisClient, "ai/inference", "disabled-key", 5, false)

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "disabled-key",
		"ttl_ms":           30000,
	}
	body, _ := json.Marshal(reqBody)

	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", w.Code)
	}

	var resp map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp["allowed"] != true || resp["lease_id"] != nil || resp["reason"] != nil {
		t.Fatalf("expected unmetered success, got %#v", resp)
	}
}

func TestAcquireHandler_InvalidConfig(t *testing.T) {
	handler, _, mr := setupTestHandler(t)

	setTestConfig(t, handler.redisClient, "ai/inference", "", 1, true)
	mr.HSet(testConfigKey("ai/inference", "invalid-config-key"), "max_concurrent", "0", "enabled", "true")

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "invalid-config-key",
		"ttl_ms":           30000,
	}
	body, _ := json.Marshal(reqBody)

	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected status 500, got %d", w.Code)
	}

	var resp map[string]interface{}
	if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if allowed, ok := resp["allowed"].(bool); !ok || allowed {
		t.Errorf("expected allowed=false for invalid config, got %#v", resp["allowed"])
	}
	if reason, ok := resp["reason"].(string); !ok || reason != "invalid_config" {
		t.Errorf("expected reason=invalid_config, got %#v", resp["reason"])
	}
}

func TestAcquireHandler_InvalidJSON(t *testing.T) {
	handler, _, _ := setupTestHandler(t)

	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader([]byte("invalid json")))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Errorf("expected status 400, got %d", w.Code)
	}
}

func TestAcquireHandler_ValidationError(t *testing.T) {
	handler, _, _ := setupTestHandler(t)

	tests := []struct {
		name    string
		reqBody map[string]interface{}
	}{
		{
			name: "empty domain",
			reqBody: map[string]interface{}{
				"upstream_cluster": "",
				"api_key":          "test-key",
				"ttl_ms":           30000,
			},
		},
		{
			name: "invalid ttl_ms",
			reqBody: map[string]interface{}{
				"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
				"api_key":          "test-key",
				"ttl_ms":           0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body, _ := json.Marshal(tt.reqBody)
			req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()

			handler.ServeHTTP(w, req)

			if w.Code != http.StatusBadRequest {
				t.Errorf("expected status 400, got %d", w.Code)
			}
		})
	}
}

func TestAcquireHandler_LeaseExpiredAutoRecovery(t *testing.T) {
	handler, _, mr := setupTestHandler(t)

	setTestConfig(t, handler.redisClient, "ai/inference", "test-key", 1, true)

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "test-key",
		"ttl_ms":           100,
	}

	body1, _ := json.Marshal(reqBody)
	req1 := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body1))
	req1.Header.Set("Content-Type", "application/json")
	w1 := httptest.NewRecorder()
	handler.ServeHTTP(w1, req1)
	if w1.Code != http.StatusOK {
		t.Fatalf("expected first acquire status 200, got %d", w1.Code)
	}

	mr.FastForward(200 * time.Millisecond)
	time.Sleep(120 * time.Millisecond)

	body2, _ := json.Marshal(reqBody)
	req2 := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body2))
	req2.Header.Set("Content-Type", "application/json")
	w2 := httptest.NewRecorder()
	handler.ServeHTTP(w2, req2)

	if w2.Code != http.StatusOK {
		t.Fatalf("expected second acquire status 200, got %d", w2.Code)
	}

	var resp map[string]interface{}
	if err := json.NewDecoder(w2.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if allowed, ok := resp["allowed"].(bool); !ok || !allowed {
		t.Fatalf("expected allowed=true after lease expiry, got %#v", resp["allowed"])
	}
}

func TestAcquireHandler_RedisNetworkError(t *testing.T) {
	handler, _, mr := setupTestHandler(t)

	// Close miniredis to simulate network error
	mr.Close()

	reqBody := map[string]interface{}{
		"upstream_cluster": "outbound|8000||inference.ai.svc.cluster.local",
		"api_key":          "test-key",
		"ttl_ms":           30000,
	}
	body, _ := json.Marshal(reqBody)

	req := httptest.NewRequest(http.MethodPost, "/acquire", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d", w.Code)
	}
}
