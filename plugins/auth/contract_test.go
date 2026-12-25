package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
)

func TestRequest(t *testing.T) {
	c, ok := parseConfig([]byte(`{"enabled":true,"auth_service_cluster":"auth-service","api_key_header":["X-Key","Authorization"],"user_id_header":["User","Other"]}`))
	if !ok || c.Timeout != 100 {
		t.Fatal("configuration")
	}
	for i, tc := range []struct {
		pairs [][2]string
		key   string
	}{
		{nil, ""},
		{[][2]string{{"X-Key", ""}}, ""},
		{[][2]string{{"Authorization", "Basic foo"}}, ""},
		{[][2]string{{"Authorization", "Bearer foo,bar"}}, ""},
		{[][2]string{{"X-Key", "a"}, {"x-key", "b"}}, ""},
		{[][2]string{{"X-Key", "a"}, {"x-key", "b"}, {"Authorization", "Bearer secret"}}, "secret"},
		{[][2]string{{"x-key", "first"}, {"Authorization", "Bearer secret"}}, "first"},
	} {
		pairs := append(tc.pairs, [2]string{":method", "PATCH"}, [2]string{":path", "/A//%2F?hidden"}, [2]string{"user", "a"}, [2]string{"USER", "a"}, [2]string{"Other", " X "})
		r, ok := buildRequest("ai/pool", c, pairs)
		if !ok || r.User != " X " || r.Path != "/A//%2F" || r.Method != "PATCH" {
			t.Fatalf("unexpected request metadata in case %d", i)
		}
		if tc.key != "" && r.Hash != credentials.HashAPIKey([]byte(tc.key)) {
			t.Fatal("digest")
		}
		b, _ := json.Marshal(r)
		var fields map[string]any
		if json.Unmarshal(b, &fields) != nil || fields["service"] != "ai/pool" {
			t.Fatal("missing pool service")
		}
		want := 4 // service, user_id, method, path
		if tc.key != "" {
			want++
		}
		if len(fields) != want {
			t.Fatal("unexpected request field count")
		}
		if strings.Contains(string(b), "secret") || strings.Contains(string(b), "hidden") || strings.Contains(string(b), "api_key_hash") != (tc.key != "") {
			t.Fatal("unexpected fields")
		}
	}
}

func TestDecisions(t *testing.T) {
	for key, denial := range denials {
		d, ok := parseDecision([]byte(`{"allowed":false,"reason":"` + key + `"}`))
		if !ok || d.allowed || d.reason != key || !json.Valid(denial.body(key)) {
			t.Fatal(key)
		}
	}
	for _, bad := range []string{
		`{}`, `null`, `{"reason":"missing_api_key"}`, `{"allowed":false}`,
		`{"allowed":null,"reason":"missing_api_key"}`, `{"allowed":"false","reason":"missing_api_key"}`,
		`{"allowed":false,"reason":"internal_error"}`, `{"allowed":false,"reason":"authorized"}`,
		`{"allowed":true,"allowed":false,"reason":"invalid_api_key"}`,
		`{"allowed":false,"reason":"missing_api_key","rea\u0073on":"missing_api_key"}`,
		`{"allowed":false,"reason":"missing_api_key","error":true}`,
		`{"allowed":false,"reason":"missing_api_key"}{}`,
		`{"allowed":true,"reason":"authorized","inference_tier":1}`,
		`{"allowed":false,"reason":"missing_api_key","inference_tier":"\ud800"}`,
	} {
		if _, ok := parseDecision([]byte(bad)); ok {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestBadRejectionConfigKeepsAuth(t *testing.T) {
	c, ok := parseConfig([]byte(`{"enabled":true,"auth_service_cluster":"auth-service","api_key_header":["Authorization"],"rejection_observer_cluster":{}}`))
	if !ok || !c.Enabled || c.RejectionCluster != "" {
		t.Fatal("reporting affected auth")
	}
}
