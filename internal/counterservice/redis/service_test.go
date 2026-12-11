package redis_test

import (
	"context"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
	"github.com/stretchr/testify/require"
)

func TestCorruptCandidateStopsFallback(t *testing.T) {
	for _, field := range []string{"enabled", "periods"} {
		for _, value := range []string{"<missing>", "garbage", "0", "1.5", "TRUE"} {
			for _, key := range []string{"known", ""} {
				t.Run(field+"/"+value+"/"+key, func(t *testing.T) {
					s, client := setupTestRedis(t)
					ctx := context.Background()
					cfg := models.RateLimitConfig{Port: 8000, Service: "ai/inference", APIKeyHash: models.HashAPIKey(key), MaxConcurrent: 1, Enabled: true}
					if key != "" {
						seedDisabledShared(t, client, cfg.Service)
					}
					require.NoError(t, client.SetConfig(ctx, cfg))
					require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{APIKeyHash: models.HashAPIKey(""), Port: 9000, Service: "ai/inference", MaxConcurrent: 100, Enabled: true}))
					configKey := "rl:conn:v2:service:config:ai/inference:8000:" + sha256Hex(key)
					if value == "<missing>" {
						s.HDel(configKey, field)
					} else {
						s.HSet(configKey, field, value)
					}
					_, err := client.Acquire(ctx, models.ServiceAcquireRequest{Port: 8000, Service: cfg.Service, APIKey: "known", TTLMS: 30000})
					require.ErrorIs(t, err, redis.ErrInvalidConfig)
					for _, stored := range s.Keys() {
						require.NotContains(t, stored, "rl:conn:v2:lease")
					}
				})
			}
		}
	}
}

func TestServiceDefaultLeaseRenewalAndRuleSwitch(t *testing.T) {
	s, client := setupTestRedis(t)
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	s.SetTime(now)
	advance := func(d time.Duration) { now = now.Add(d); s.SetTime(now); s.FastForward(d) }
	seedDisabledShared(t, client, "ai/inference")
	require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{Port: 8000, Service: "ai/inference", APIKeyHash: models.HashAPIKey("known"), MaxConcurrent: 1, Enabled: true}))
	req := models.ServiceAcquireRequest{Port: 8000, Service: "ai/inference", APIKey: "known", TTLMS: 3000}
	specific, err := client.Acquire(ctx, req)
	require.NoError(t, err)
	require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{APIKeyHash: models.HashAPIKey(""), Port: 8000, Service: "ai/inference", MaxConcurrent: 1, Enabled: true}))
	require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{Port: 8000, Service: req.Service, APIKeyHash: models.HashAPIKey(req.APIKey), MaxConcurrent: 1, Enabled: false}))
	defaultLease, err := client.Acquire(ctx, req)
	require.NoError(t, err)
	for i := 0; i < 6; i++ {
		advance(time.Second)
		for _, lease := range []string{specific.LeaseID, defaultLease.LeaseID} {
			_, err := client.Renew(ctx, models.RenewRequest{LeaseID: lease, TTLMS: 3000})
			require.NoError(t, err)
		}
		_, err = client.Acquire(ctx, models.ServiceAcquireRequest{Port: 8000, Service: req.Service, TTLMS: req.TTLMS})
		require.ErrorIs(t, err, redis.ErrLimitExceeded)
	}
	_, err = client.Release(ctx, specific.LeaseID)
	require.NoError(t, err)
	_, err = client.Acquire(ctx, req)
	require.ErrorIs(t, err, redis.ErrLimitExceeded, "releasing specific lease must not affect default capacity")
	advance(4 * time.Second)
	_, err = client.Acquire(ctx, req)
	require.NoError(t, err, "expired default lease must restore capacity")
	require.ErrorIs(t, client.DeleteConfig(ctx, req.Service, req.Port, models.HashAPIKey("")), redis.ErrSharedConfigInUse)
	seedDisabledShared(t, client, req.Service)
	require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{Port: 8000, Service: req.Service, APIKeyHash: models.HashAPIKey(req.APIKey), MaxConcurrent: 1, Enabled: true}))
	fallback, err := client.Acquire(ctx, req)
	require.NoError(t, err, "disabling shared preserves an enabled independent rule")
	pointer, err := s.Get("rl:conn:v2:lease:" + fallback.LeaseID)
	require.NoError(t, err)
	require.Equal(t, "rl:conn:v2:service:leases:ai/inference:8000:"+sha256Hex("known"), pointer)
}

func TestServiceRulePriorityDefaultsAndIdentityIsolation(t *testing.T) {
	for _, specific := range []string{"enabled", "disabled", "absent"} {
		t.Run(specific, func(t *testing.T) {
			s, client := setupTestRedis(t)
			ctx := context.Background()
			require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{APIKeyHash: models.HashAPIKey(""), Service: "ai/inference", Port: 8000, MaxConcurrent: 2, Enabled: true}))
			if specific != "absent" {
				require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{Service: "ai/inference", Port: 8000, APIKeyHash: models.HashAPIKey("known"), MaxConcurrent: 1, Enabled: specific == "enabled"}))
			}
			acquire := func(service string, port int, key string) (*redis.AcquireResult, error) {
				return client.Acquire(ctx, models.ServiceAcquireRequest{Service: service, Port: port, APIKey: key, TTLMS: 30000})
			}
			first, err := acquire("ai/inference", 8000, "known")
			require.NoError(t, err)
			wantKey := ""
			if specific == "enabled" {
				wantKey = "known"
			}
			pointer, err := s.Get("rl:conn:v2:lease:" + first.LeaseID)
			require.NoError(t, err)
			require.Equal(t, "rl:conn:v2:service:leases:ai/inference:8000:"+sha256Hex(wantKey), pointer)
			if specific == "enabled" {
				for _, key := range []string{"known", "unknown"} {
					shared, err := acquire("ai/inference", 8000, key)
					require.NoError(t, err)
					pointer, err := s.Get("rl:conn:v2:lease:" + shared.LeaseID)
					require.NoError(t, err)
					require.Equal(t, "rl:conn:v2:service:leases:ai/inference:8000:"+sha256Hex(""), pointer)
				}
				_, err = acquire("ai/inference", 8000, "known")
				require.ErrorIs(t, err, redis.ErrLimitExceeded)
			} else {
				_, err = acquire("ai/inference", 8000, "")
				require.NoError(t, err)
				_, err = acquire("ai/inference", 8000, "other")
				require.ErrorIs(t, err, redis.ErrLimitExceeded)
			}
			for _, other := range []models.RateLimitConfig{{Service: "ai/inference", Port: 9000, APIKeyHash: models.HashAPIKey(""), MaxConcurrent: 1, Enabled: true}, {Service: "other/inference", Port: 8000, APIKeyHash: models.HashAPIKey(""), MaxConcurrent: 1, Enabled: true}, {Service: "ai/another", Port: 8000, APIKeyHash: models.HashAPIKey(""), MaxConcurrent: 1, Enabled: true}} {
				require.NoError(t, client.SetConfig(ctx, other))
				res, err := acquire(other.Service, other.Port, "")
				require.NoError(t, err)
				require.NotEmpty(t, res.LeaseID)
			}
			unmetered, err := acquire("ai/unconfigured", 8000, "")
			require.NoError(t, err)
			require.Empty(t, unmetered.LeaseID)
		})
	}
}
