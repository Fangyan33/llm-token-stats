package redis_test

import (
	"context"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
	"github.com/stretchr/testify/require"
)

func TestRenewKeepsSlotBeyondOriginalTTL(t *testing.T) {
	s, client := setupTestRedis(t)
	now := time.Unix(1700000000, 0)
	s.SetTime(now)
	advance := func(d time.Duration) {
		now = now.Add(d)
		s.SetTime(now)
		s.FastForward(d)
	}
	ctx := context.Background()
	seedDisabledShared(t, client, "ai/inference")
	require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{
		Port: 8000, Service: "ai/inference", APIKeyHash: models.HashAPIKey("key001"), MaxConcurrent: 1, Enabled: true,
	}))
	req := models.ServiceAcquireRequest{Port: 8000, Service: "ai/inference", APIKey: "key001", TTLMS: 3000}
	lease, err := client.Acquire(ctx, req)
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		advance(time.Second)
		renewed, err := client.Renew(ctx, models.RenewRequest{LeaseID: lease.LeaseID, TTLMS: 3000})
		require.NoError(t, err)
		require.True(t, renewed.Renewed)
		_, err = client.Acquire(ctx, req)
		require.ErrorIs(t, err, redis.ErrLimitExceeded)
		members, err := s.ZMembers("rl:conn:v2:service:leases:ai/inference:8000:" + sha256Hex("key001"))
		require.NoError(t, err)
		require.Equal(t, []string{lease.LeaseID}, members)
	}
	advance(4 * time.Second)
	_, err = client.Acquire(ctx, req)
	require.NoError(t, err, "slot must recover when renewal stops")
}

func TestRenewDoesNotResurrectLostLease(t *testing.T) {
	for _, loss := range []string{"released", "pointer expired", "score expired", "member missing", "never existed"} {
		t.Run(loss, func(t *testing.T) {
			s, client := setupTestRedis(t)
			ctx := context.Background()
			now := time.Unix(1700000000, 0)
			s.SetTime(now)
			seedDisabledShared(t, client, "ai/inference")
			require.NoError(t, client.SetConfig(ctx, models.RateLimitConfig{
				Port: 8000, Service: "ai/inference", APIKeyHash: models.HashAPIKey("key001"), MaxConcurrent: 1, Enabled: true,
			}))
			lease, err := client.Acquire(ctx, models.ServiceAcquireRequest{Port: 8000, Service: "ai/inference", APIKey: "key001", TTLMS: 3000})
			require.NoError(t, err)
			leasesKey := "rl:conn:v2:service:leases:ai/inference:8000:" + sha256Hex("key001")
			switch loss {
			case "released":
				_, err = client.Release(ctx, lease.LeaseID)
				require.NoError(t, err)
			case "pointer expired":
				s.FastForward(4 * time.Second)
			case "score expired":
				// Leave the pointer present to test the separate score check.
				s.SetTime(now.Add(4 * time.Second))
			case "member missing":
				require.NoError(t, client.Rdb().ZRem(ctx, leasesKey, lease.LeaseID).Err())
			case "never existed":
				lease.LeaseID = "unknown-lease"
			}
			result, err := client.Renew(ctx, models.RenewRequest{LeaseID: lease.LeaseID, TTLMS: 3000})
			require.ErrorIs(t, err, redis.ErrLeaseNotFound)
			require.False(t, result.Renewed)
			require.False(t, s.Exists("rl:conn:v2:lease:"+lease.LeaseID))
		})
	}
}
