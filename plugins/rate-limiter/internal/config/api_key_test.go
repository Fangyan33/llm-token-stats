package config

import (
	"reflect"
	"testing"
)

func TestAPIKeyHeaderConfiguration(t *testing.T) {
	for _, tc := range []struct {
		input string
		valid bool
		want  []string
	}{
		{"", true, []string{}}, {"null", true, []string{}}, {"[]", true, []string{}},
		{"[X-API-Key, Authorization]", true, []string{"x-api-key", "authorization"}},
		{"''", false, nil}, {"Authorization", false, nil}, {"[null]", false, nil}, {"[123]", false, nil},
		{"['']", false, nil}, {"['bad header']", false, nil}, {"[Authorization, authorization]", false, nil},
		{"[a,b,c,d,e,f,g,h,i]", false, nil},
	} {
		data := "distributed_limit:\n  enabled: false\n"
		if tc.input != "" {
			data += "api_key_header: " + tc.input + "\n"
		}
		cfg, err := Parse([]byte(data))
		if (err == nil) != tc.valid {
			t.Fatalf("acceptance mismatch for %q: %v", tc.input, err)
		}
		if tc.valid && !reflect.DeepEqual([]string(cfg.APIKeyHeader), tc.want) {
			t.Fatalf("normalization mismatch for %q", tc.input)
		}
	}
}
