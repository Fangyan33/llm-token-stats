package plugin

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"github.com/stretchr/testify/require"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func TestConfiguredAPIKeySourcesForConcurrentAndToken(t *testing.T) {
	for _, tokenQuota := range []bool{false, true} {
		for _, tc := range []struct{ name, config, custom, auth, want string }{
			{"priority", "[X-API-Key, Authorization]", "raw-key", "Bearer auth-key", "raw-key"},
			{"fallback", "[X-API-Key, Authorization]", "one,two", "Bearer auth-key", "auth-key"},
			{"no-strip", "[X-API-Key, Authorization]", "Bearer raw-key", "Bearer auth-key", "auth-key"},
			{"all-invalid", "[X-API-Key, Authorization]", "one,two", "Basic auth-key", ""},
			{"empty", "[]", "raw-key", "Bearer auth-key", ""},
			{"null", "null", "raw-key", "Bearer auth-key", ""},
			{"omitted", "", "raw-key", "Bearer auth-key", ""},
		} {
			t.Run(tc.name+map[bool]string{false: "/concurrent", true: "/token"}[tokenQuota], func(t *testing.T) {
				root, host, _ := newRenewalHost(t, nil)
				cfg := strings.ReplaceAll(renewalTestConfig, "api_key_header: [Authorization]\n", "")
				if tc.config != "" {
					cfg += "api_key_header: " + tc.config + "\n"
				}
				if tokenQuota {
					cfg += "token_quota:\n  enabled: true\n"
				}
				require.NoError(t, root.LoadConfiguration([]byte(cfg)))
				require.NoError(t, host.SetProperty([]string{"request", "headers", "x-api-key"}, []byte(tc.custom)))
				require.NoError(t, host.SetProperty([]string{"request", "headers", "authorization"}, []byte(tc.auth)))
				require.NoError(t, host.SetProperty([]string{"request", "time"}, []byte{0, 0, 0, 0, 0, 0, 0, 1}))
				require.NoError(t, host.SetProperty([]string{"request", "headers", "user-id"}, []byte("alice")))
				id := host.InitializeHttpContext()
				require.Equal(t, types.ActionPause, host.CallOnRequestHeaders(id, [][2]string{{":authority", "api.example.com"}, {"x-api-key", tc.custom}, {"authorization", tc.auth}, {"user-id", "alice"}}, false))
				calls := host.GetCalloutAttributesFromContext(id)
				require.Len(t, calls, 1)
				if tokenQuota && tc.want != "" {
					var request map[string]any
					require.NoError(t, json.Unmarshal(calls[0].Body, &request))
					require.Equal(t, credentials.HashAPIKey([]byte(tc.want)), request["api_key_hash"])
					require.NotContains(t, request, "api_key")
				} else {
					var request models.AcquireRequest
					require.NoError(t, json.Unmarshal(calls[0].Body, &request))
					require.Equal(t, tc.want, request.APIKey)
				}
			})
		}
	}
}
