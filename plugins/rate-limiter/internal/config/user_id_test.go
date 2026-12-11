package config

import (
	"reflect"
	"testing"
)

func TestUserIDHeaderConfiguration(t *testing.T) {
	for _, tc := range []struct {
		input string
		valid bool
		want  []string
	}{
		{"", true, []string{"user-id"}},
		{"[]", true, []string{}},
		{"[X-User, user-id]", true, []string{"x-user", "user-id"}},
		{"null", false, nil}, {"''", false, nil}, {"user-id", false, nil},
		{"[null]", false, nil}, {"[123]", false, nil}, {"[true]", false, nil},
		{"['']", false, nil}, {"['bad header']", false, nil},
		{"[user-id, User-ID]", false, nil}, {"[a,b,c,d,e,f,g,h,i]", false, nil},
		{"[Authorization]", false, nil}, {"[cookie]", false, nil},
		{"[x-api-key]", false, nil}, {"[x-remote-data]", false, nil},
	} {
		t.Run(tc.input, func(t *testing.T) {
			data := "distributed_limit:\n  enabled: false\n"
			if tc.input != "" {
				data += "user_id_header: " + tc.input + "\n"
			}
			cfg, err := Parse([]byte(data))
			if (err == nil) != tc.valid {
				t.Fatalf("acceptance mismatch: %v", err)
			}
			if tc.valid && !reflect.DeepEqual([]string(cfg.UserIDHeader), tc.want) {
				t.Fatalf("got %v, want %v", cfg.UserIDHeader, tc.want)
			}
		})
	}
}
