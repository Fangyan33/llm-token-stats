package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/stretchr/testify/require"
)

func TestConfigWritePeriodsAndMaxConcurrent(t *testing.T) {
	for _, tc := range []struct {
		name, fields string
		status       int
		stored       string
	}{
		{"empty", `"max_concurrent":10,"periods":[]`, 200, `[{"max_concurrent":"10"}]`},
		{"null", `"max_concurrent":10,"periods":null`, 200, `[{"max_concurrent":"10"}]`},
		{"zero", `"max_concurrent":0,"periods":[]`, 200, `[{"max_concurrent":"0"}]`},
		{"schedule", `"periods":[{"start":"09:00","end":"18:00","max_concurrent":2}]`, 200, `[{"start":"09:00","end":"18:00","max_concurrent":"2"}]`},
		{"both", `"max_concurrent":10,"periods":[{"start":"09:00","end":"18:00","max_concurrent":2}]`, 400, ""},
		{"empty without limit", `"periods":[]`, 400, ""},
		{"null without limit", `"periods":null`, 400, ""},
		{"null limit", `"max_concurrent":null,"periods":[{"max_concurrent":2}]`, 400, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acquire, _, mr := setupTestHandler(t)
			configs := NewConfigHandler(acquire.redisClient)
			body := `{"service":"ai/inference","port":8000,"enabled":true,"api_key_hash":"` + models.HashAPIKey("") + `",` + tc.fields + `}`
			result := serviceRequest(configs, http.MethodPut, "/conn-quota", body)
			require.Equal(t, tc.status, result.Code, result.Body.String())
			key := testConfigKey("ai/inference", "")
			if tc.status == 200 {
				require.JSONEq(t, tc.stored, mr.HGet(key, "periods"))
			} else {
				require.False(t, mr.Exists(key))
			}
		})
	}
}

func TestConfigWriteValidationDoesNotMutateRedis(t *testing.T) {
	acquire, _, mr := setupTestHandler(t)
	configs := NewConfigHandler(acquire.redisClient)
	setTestConfig(t, acquire.redisClient, "ai/inference", "", 1, false)
	original := `{"service":"ai/inference","port":8000,"max_concurrent":2,"enabled":true,"description":"original","api_key_hash":"7117fff2d0fd294462b3c802b7cb8753579f23f3946b99cf55f38e873f013f10"}`
	require.Equal(t, 200, serviceRequest(configs, http.MethodPut, "/conn-quota", original).Code)
	key := testConfigKey("ai/inference", "known")
	before, err := acquire.redisClient.Rdb().HGetAll(context.Background(), key).Result()
	require.NoError(t, err)
	keys := mr.Keys()
	cases := map[string]any{
		"missing enabled": nil, "null enabled": nil, "string enabled": "true", "number enabled": 1,
		"bad hash": "wrong", "empty hash": "", "null hash": nil, "number hash": 1,
		"null key": nil, "number key": 1, "null description": nil, "removed tier": "premium",
		"null tier": nil, "fraction limit": 1.5,
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			payload := map[string]any{"service": "ai/inference", "port": 8000, "api_key_hash": models.HashAPIKey("known"), "max_concurrent": 3, "enabled": true}
			switch name {
			case "missing enabled":
				delete(payload, "enabled")
			case "null enabled", "string enabled", "number enabled":
				payload["enabled"] = value
			case "bad hash", "empty hash", "null hash", "number hash":
				payload["api_key_hash"] = value
			case "null key", "number key":
				payload["api_key"] = value
			case "null description":
				payload["description"] = value
			case "removed tier", "null tier":
				payload["tier"] = value
			case "fraction limit":
				payload["max_concurrent"] = value
			}
			body, err := json.Marshal(payload)
			require.NoError(t, err)
			result := serviceRequest(configs, http.MethodPut, "/conn-quota", string(body))
			require.Equal(t, 400, result.Code, result.Body.String())
			after, err := acquire.redisClient.Rdb().HGetAll(context.Background(), key).Result()
			require.NoError(t, err)
			require.Equal(t, before, after)
			require.ElementsMatch(t, keys, mr.Keys())
		})
	}
	for _, body := range []string{original + ` {}`, original + ` null`, original + ` garbage`} {
		require.Equal(t, 400, serviceRequest(configs, http.MethodPut, "/conn-quota", body).Code)
	}
	for _, suffix := range []string{
		`,"api_key_hash":"wrong","API_KEY_HASH":null}`,
		`,"api_key_hash":"wrong","API_KEY_HASH":"` + models.HashAPIKey("known") + `"}`,
		`,"Tier":null}`,
	} {
		body := strings.TrimSuffix(original, "}") + suffix
		require.Equal(t, 400, serviceRequest(configs, http.MethodPut, "/conn-quota", body).Code)
	}
}

func TestConfigViewsHashGuardAndNormalizedCRUD(t *testing.T) {
	acquire, _, mr := setupTestHandler(t)
	configs := NewConfigHandler(acquire.redisClient)
	setTestConfig(t, acquire.redisClient, "ai/inference", "", 1, false)
	payload := map[string]any{"service": "ai/inference", "port": 8000, "api_key_hash": models.HashAPIKey("Known key "), "enabled": true, "max_concurrent": 2, "description": "保留描述"}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	result := serviceRequest(configs, http.MethodPut, "/conn-quota", string(body))
	require.Equal(t, 200, result.Code, result.Body.String())
	key := testConfigKey("ai/inference", "Known key ")
	keys := mr.Keys()
	fields, err := acquire.redisClient.Rdb().HGetAll(context.Background(), key).Result()
	require.NoError(t, err)
	require.NotContains(t, fields, "api_key")
	require.NotContains(t, fields, "api_key_hash")
	require.NotContains(t, fields, "tier")
	get := serviceRequest(configs, http.MethodGet, "/conn-quota?service=ai/inference&port=8000&api_key_hash=8541e9fed46e4c90730451be39523114315cd37546917ee843f3f3d39e052dce", "")
	require.Equal(t, 200, get.Code, get.Body.String())
	var view map[string]any
	require.NoError(t, json.Unmarshal(get.Body.Bytes(), &view))
	require.Equal(t, "ai/inference", view["service"])
	require.Equal(t, models.HashAPIKey("Known key "), view["api_key_hash"])
	require.NotContains(t, view, "api_key")
	require.NotContains(t, view, "tier")
	list := serviceRequest(configs, http.MethodGet, "/conn-quotas", "")
	require.Equal(t, 200, list.Code)
	var page struct {
		Configs []map[string]any `json:"configs"`
	}
	require.NoError(t, json.Unmarshal(list.Body.Bytes(), &page))
	require.Len(t, page.Configs, 2)
	require.NotContains(t, page.Configs[0], "api_key")
	listed, err := json.Marshal(page.Configs[0])
	require.NoError(t, err)
	require.Equal(t, 400, serviceRequest(configs, http.MethodPut, "/conn-quota", string(listed)).Code)
	require.Equal(t, 400, serviceRequest(configs, http.MethodPut, "/conn-quota", get.Body.String()).Code)
	require.ElementsMatch(t, keys, mr.Keys(), "query round-trip must not create a domain rule")
	require.Equal(t, 200, serviceRequest(configs, http.MethodDelete, "/conn-quota?service=ai/inference&port=8000&api_key_hash=8541e9fed46e4c90730451be39523114315cd37546917ee843f3f3d39e052dce", "").Code)
	require.Equal(t, 200, serviceRequest(configs, http.MethodDelete, "/conn-quota?service=ai/inference&port=8000&api_key_hash=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "").Code)
	require.Empty(t, mr.Keys())
	// Empty-key views can round-trip because their hash correctly identifies a domain rule.
	hash := models.HashAPIKey("")
	put := serviceRequest(configs, http.MethodPut, "/conn-quota", `{"service":"ai/inference","port":8000,"max_concurrent":1,"enabled":false,"api_key_hash":"`+hash+`"}`)
	require.Equal(t, 200, put.Code, put.Body.String())
	require.Equal(t, "false", mr.HGet(testConfigKey("ai/inference", ""), "enabled"))
}

func TestDescriptionOmittedPreservesAndExplicitEmptyClears(t *testing.T) {
	acquire, _, mr := setupTestHandler(t)
	configs := NewConfigHandler(acquire.redisClient)
	for _, tc := range []struct{ extra, want string }{
		{`,"description":"first"`, "first"},
		{"", "first"},
		{`,"description":"second"`, "second"},
		{`,"description":""`, ""},
	} {
		body := `{"service":"ai/inference","port":8000,"max_concurrent":1,"api_key_hash":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","enabled":true` + tc.extra + `}`
		result := serviceRequest(configs, http.MethodPut, "/conn-quota", body)
		require.Equal(t, 200, result.Code, result.Body.String())
		require.Equal(t, tc.want, mr.HGet(testConfigKey("ai/inference", ""), "description"))
	}
	fields, err := acquire.redisClient.Rdb().HGetAll(context.Background(), testConfigKey("ai/inference", "")).Result()
	require.NoError(t, err)
	require.NotContains(t, fields, "description")
}

func TestCorruptRedisConfigIsNotReportedAsDisabled(t *testing.T) {
	for _, field := range []string{"enabled", "periods"} {
		for _, value := range []string{"<missing>", "garbage", "TRUE", "0", "1.5"} {
			t.Run(field+"/"+value, func(t *testing.T) {
				acquire, _, mr := setupTestHandler(t)
				configs := NewConfigHandler(acquire.redisClient)
				setTestConfig(t, acquire.redisClient, "ai/inference", "known", 1, true)
				setTestConfig(t, acquire.redisClient, "ai/inference", "", 100, true)
				key := testConfigKey("ai/inference", "known")
				if value == "<missing>" {
					mr.HDel(key, field)
				} else {
					mr.HSet(key, field, value)
				}
				result := serviceRequest(acquire, http.MethodPost, "/acquire", `{"upstream_cluster":"outbound|8000||inference.ai.svc.cluster.local","api_key":"known","ttl_ms":1000}`)
				require.Equal(t, 500, result.Code, result.Body.String())
				require.Contains(t, result.Body.String(), `"reason":"invalid_config"`)
				for _, path := range []string{"/conn-quota?service=ai/inference&port=8000&api_key_hash=7117fff2d0fd294462b3c802b7cb8753579f23f3946b99cf55f38e873f013f10", "/conn-quotas"} {
					get := serviceRequest(configs, http.MethodGet, path, "")
					require.Equal(t, 500, get.Code, get.Body.String())
					require.NotContains(t, get.Body.String(), `"enabled":false`)
				}
				for _, key := range mr.Keys() {
					require.False(t, strings.HasPrefix(key, "rl:conn:v2:lease"), key)
				}
			})
		}
	}
}
