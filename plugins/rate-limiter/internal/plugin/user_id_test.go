package plugin

import (
	"encoding/json"
	"strings"
	"testing"

	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/stretchr/testify/require"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func TestTokenQuotaConfiguredUserID(t *testing.T) {
	for _, tc := range []struct {
		name, config string
		headers      [][2]string
		want         string
	}{
		{"default", "", [][2]string{{"user-id", "默认用户"}}, "默认用户"},
		{"priority", "[X-User, user-id]", [][2]string{{"X-USER", "first"}, {"user-id", "second"}}, "first"},
		{"fallback", "[x-user, user-id]", [][2]string{{"user-id", "fallback"}}, "fallback"},
		{"duplicate", "[x-user, user-id]", [][2]string{{"x-user", "a"}, {"X-User", "b"}, {"user-id", "fallback"}}, "fallback"},
		{"whitespace", "[x-user, user-id]", [][2]string{{"x-user", " \t"}, {"user-id", "fallback"}}, "fallback"},
		{"control", "[x-user, user-id]", [][2]string{{"x-user", "a\x7fb"}, {"user-id", "fallback"}}, "fallback"},
		{"utf8", "[x-user, user-id]", [][2]string{{"x-user", "\xff"}, {"user-id", "fallback"}}, "fallback"},
		{"oversize", "[x-user, user-id]", [][2]string{{"x-user", strings.Repeat("x", 513)}, {"user-id", "fallback"}}, "fallback"},
		{"preserve", "[x-user]", [][2]string{{"x-user", " 用户\t "}}, " 用户\t "},
		{"disabled", "[]", [][2]string{{"user-id", "ignored"}}, ""},
		{"missing", "[x-user]", [][2]string{{"user-id", "ignored"}}, ""},
		{"invalid", "[x-user]", [][2]string{{"x-user", ""}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, host, _ := newRenewalHost(t, nil)
			cfg := renewalTestConfig + "token_quota:\n  enabled: true\n"
			if tc.config != "" {
				cfg += "user_id_header: " + tc.config + "\n"
			}
			require.NoError(t, root.LoadConfiguration([]byte(cfg)))
			require.NoError(t, host.SetProperty([]string{"request", "time"}, []byte{0, 0, 0, 0, 0, 0, 0, 1}))
			require.NoError(t, host.SetProperty([]string{"request", "headers", "authorization"}, []byte("Bearer key")))
			id := host.InitializeHttpContext()
			headers := append([][2]string{{":authority", "api.example.com"}, {"authorization", "Bearer key"}}, tc.headers...)
			for i := range headers {
				headers[i][0] = strings.ToLower(headers[i][0])
			}
			require.Equal(t, types.ActionPause, host.CallOnRequestHeaders(id, headers, false))
			calls := host.GetCalloutAttributesFromContext(id)
			require.Len(t, calls, 1)
			var check q.CheckRequest
			require.NoError(t, json.Unmarshal(calls[0].Body, &check))
			require.Equal(t, "api.example.com", check.RequestHost)
			require.Equal(t, tc.want, check.UserID)
			require.Equal(t, headers, host.GetCurrentRequestHeaders(id))
			decision := `{"decision":"allow"}`
			if tc.want == "" {
				decision = `{"decision":"missing_user_id"}`
			}
			host.CallOnHttpCallResponse(calls[0].CalloutID, [][2]string{{":status", "200"}}, nil, []byte(decision))
			if tc.want == "" {
				require.NotNil(t, host.GetSentLocalResponse(id))
				require.Equal(t, uint32(400), host.GetSentLocalResponse(id).StatusCode)
			} else {
				require.Nil(t, host.GetSentLocalResponse(id))
				require.Len(t, host.GetCalloutAttributesFromContext(id), 2, "allowed token check continues concurrent limiting")
			}
		})
	}
}
