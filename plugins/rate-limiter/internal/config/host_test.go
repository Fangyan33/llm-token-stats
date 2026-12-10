package config_test

import (
	"testing"

	"github.com/Fangyan33/llm-token-stats/plugins/rate-limiter/internal/config"
	"github.com/stretchr/testify/require"
)

func TestDomainConfiguration(t *testing.T) {
	for _, domains := range []string{"", "accepted_request_hosts: []\n", "accepted_request_hosts: null\n"} {
		cfg, err := config.Parse([]byte(domains + enabled))
		require.NoError(t, err)
		require.Empty(t, cfg.AcceptedRequestHosts)
	}
	cfg, err := config.Parse([]byte("accepted_request_hosts: ['API.Example.COM.', '*.Example.ORG.']\n" + enabled))
	require.NoError(t, err)
	require.Equal(t, config.HostPatterns{"api.example.com", "*.example.org"}, cfg.AcceptedRequestHosts)
	for _, domains := range []string{
		"api.example.com", "42", "{}", "[42]", "[true]", "[null]", "['']", "['  ']",
		"first:port", "['*.']", "['*.*.example.com']", "['api-*.example.com']", "['example.*']",
		"['https://example.com']", "['example.com/path']", "['example.com:bad']", "['.example.com']",
	} {
		t.Run(domains, func(t *testing.T) {
			_, err := config.Parse([]byte("accepted_request_hosts: " + domains + "\n" + enabled))
			require.Error(t, err)
		})
	}
}
