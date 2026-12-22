package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSimulator(t *testing.T) {
	h := handler()
	for _, tc := range []struct {
		key  string
		want decision
	}{
		{"", decision{Reason: "missing_api_key"}},
		{"unknown", decision{Reason: "service_not_allowed"}},
		{"key-high", decision{"test-high", "Test high", true, "authorized", "high"}},
		{"key-high-b", decision{"test-high", "Test high", true, "authorized", "high"}},
		{"key-middle", decision{"test-middle", "Test middle", true, "authorized", "middle"}},
		{"key-low", decision{"test-low", "Test low", true, "authorized", "low"}},
	} {
		req := map[string]string{"method": "POST", "path": "/", "service": "ai/pool"}
		if tc.key != "" {
			req["api_key_hash"] = fmt.Sprintf("%x", sha256.Sum256([]byte(tc.key)))
		}
		b, _ := json.Marshal(req)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/authorize", strings.NewReader(string(b))))
		var got decision
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got != tc.want {
			t.Errorf("got %d %+v, want %+v", w.Code, got, tc.want)
		}
	}
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"GET", "/healthz", "", 200}, {"GET", "/authorize", "", 405}, {"POST", "/authorize", "{", 400}, {"POST", "/authorize", "{}", 400},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.status {
			t.Errorf("%s %s: %d", tc.method, tc.path, w.Code)
		}
	}
}
