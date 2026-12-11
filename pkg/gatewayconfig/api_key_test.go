package gatewayconfig

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

func TestAPIKeyHeaderConfiguration(t *testing.T) {
	template, err := os.ReadFile("../../configs/gateway-observer.example.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		value any
		valid bool
		want  []string
	}{
		{nil, true, []string{}}, {[]string{}, true, []string{}},
		{[]string{"X-API-Key", "Authorization"}, true, []string{"x-api-key", "authorization"}},
		{"", false, nil}, {"Authorization", false, nil}, {[]any{nil}, false, nil}, {[]any{123}, false, nil},
		{[]string{""}, false, nil}, {[]string{"bad header"}, false, nil}, {[]string{":authority"}, false, nil},
		{[]string{"Authorization", "authorization"}, false, nil},
		{[]string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}, false, nil},
		{[]string{strings.Repeat("x", 129)}, false, nil},
	} {
		var raw map[string]any
		json.Unmarshal(template, &raw)
		raw["api_key_header"] = tc.value
		data, _ := json.Marshal(raw)
		cfg, err := Decode(data)
		if (err == nil) != tc.valid {
			t.Fatalf("config acceptance mismatch for %T: %v", tc.value, err)
		}
		if tc.valid && !reflect.DeepEqual(cfg.APIKeyHeader, tc.want) {
			t.Fatal("normalization mismatch")
		}
	}
	var raw map[string]any
	json.Unmarshal(template, &raw)
	delete(raw, "api_key_header")
	data, _ := json.Marshal(raw)
	cfg, err := Decode(data)
	if err != nil || len(cfg.APIKeyHeader) != 0 {
		t.Fatal("missing field must disable extraction", err)
	}
}
