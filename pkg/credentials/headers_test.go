package credentials

import (
	"errors"
	"strings"
	"testing"
)

func TestFromHeaders(t *testing.T) {
	for _, tc := range []struct {
		name   string
		names  []string
		values map[string]string
		want   string
	}{
		{"disabled", nil, map[string]string{"authorization": "Bearer ignored"}, ""},
		{"priority", []string{"x-api-key", "authorization"}, map[string]string{"x-api-key": "Raw-Key", "authorization": "Bearer fallback"}, "Raw-Key"},
		{"bearer", []string{"authorization"}, map[string]string{"authorization": "bEaReR   Mixed-Key"}, "Mixed-Key"},
		{"bare-auth", []string{"authorization"}, map[string]string{"authorization": "bare"}, ""},
		{"missing", []string{"missing", "authorization"}, map[string]string{"authorization": "Bearer fallback"}, "fallback"},
		{"duplicate", []string{"x-api-key", "authorization"}, map[string]string{"x-api-key": "one,two", "authorization": "Bearer fallback"}, "fallback"},
		{"auth-duplicate", []string{"authorization", "x-api-key"}, map[string]string{"authorization": "Bearer a,Bearer b", "x-api-key": "fallback"}, "fallback"},
		{"no-trim", []string{"x-api-key", "authorization"}, map[string]string{"x-api-key": " raw ", "authorization": "Bearer fallback"}, "fallback"},
		{"no-bearer-strip", []string{"x-api-key"}, map[string]string{"x-api-key": "Bearer raw"}, ""},
		{"unicode", []string{"x-api-key"}, map[string]string{"x-api-key": "密钥"}, ""},
		{"limit", []string{"x-api-key"}, map[string]string{"x-api-key": strings.Repeat("a", 4096)}, strings.Repeat("a", 4096)},
		{"oversize", []string{"x-api-key"}, map[string]string{"x-api-key": strings.Repeat("a", 4097)}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buffers [][]byte
			got := FromHeaders(tc.names, func(name string) ([]byte, error) {
				value, ok := tc.values[name]
				if !ok {
					return nil, errors.New("missing")
				}
				b := []byte(value)
				buffers = append(buffers, b)
				return b, nil
			})
			if string(got) != tc.want {
				t.Fatal("unexpected selection")
			}
			for _, b := range buffers {
				for _, v := range b {
					if v != 0 {
						t.Fatal("temporary credential not cleared")
					}
				}
			}
		})
	}
}
