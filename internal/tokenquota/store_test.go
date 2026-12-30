package tokenquota

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func quotaStore(t *testing.T) (*Store, *miniredis.Miniredis, int64, q.Rule) {
	t.Helper()
	memory := miniredis.RunT(t)
	now := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	memory.SetTime(now)
	client := redis.NewClient(&redis.Options{Addr: memory.Addr()})
	t.Cleanup(func() { client.Close() })
	s := NewStore(client, "rl:")
	rule := q.Rule{Service: "default/service-1", APIKeyHash: credentials.HashAPIKey([]byte("key001")), Enabled: true, Periods: []q.Period{{MaxTokens: 10}}}
	require.NoError(t, s.Write(context.Background(), rule))
	return s, memory, now.UnixMilli(), rule
}
func charge(rule q.Rule, user, id string, started, input int64) Submission {
	return Submission{ID: id, StartedMS: started, Charge: q.Charge{Service: rule.Service, APIKeyHash: rule.APIKeyHash, UserID: user, Input: input, Resolution: "pending_rule"}}
}
func TestRuleAndIdempotentDebit(t *testing.T) {
	ctx := context.Background()
	s, memory, now, rule := quotaStore(t)
	c := charge(rule, "alice", "observation", now, 9007199254740993)
	c.Charge.Output = 1
	for _, want := range []string{"applied", "already_applied"} {
		got, err := s.Settle(ctx, c)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	c.Charge.Output++
	got, err := s.Settle(ctx, c)
	require.NoError(t, err)
	require.Equal(t, "conflict", got)
	u, err := s.Usage(ctx, rule.Service, rule.APIKeyHash, "alice", now, true)
	require.NoError(t, err)
	require.EqualValues(t, 9007199254740994, u.Used)
	u, err = s.Usage(ctx, rule.Service, rule.APIKeyHash, "bob", now, true)
	require.NoError(t, err)
	require.EqualValues(t, 0, u.Used)
	require.EqualValues(t, 10, u.Remaining)
	overflow := charge(rule, "alice", "overflow", now, math.MaxInt64)
	got, err = s.Settle(ctx, overflow)
	require.NoError(t, err)
	require.Equal(t, "invalid_or_overflow", got)
	require.False(t, memory.Exists(s.prefix+"seen:overflow"))
}

func TestMissingUsageAndRules(t *testing.T) {
	ctx := context.Background()
	s, memory, now, rule := quotaStore(t)
	id := q.Digest(rule.Service, rule.APIKeyHash)
	// A stale marker from an earlier deployment must have no effect.
	require.NoError(t, memory.Set(s.prefix+"state", "recovering"))
	got, err := s.Settle(ctx, charge(rule, "alice", "first", now, 10))
	require.NoError(t, err)
	require.Equal(t, "applied", got)
	require.True(t, memory.Del(s.usedKey(id)))
	u, err := s.Usage(ctx, rule.Service, rule.APIKeyHash, "alice", now, true)
	require.NoError(t, err)
	require.True(t, u.Matched)
	require.Zero(t, u.Used)
	require.EqualValues(t, 10, u.Remaining)

	memory.FlushAll()
	u, err = s.Usage(ctx, rule.Service, rule.APIKeyHash, "alice", now, false)
	require.NoError(t, err)
	require.False(t, u.Matched)
	got, err = s.Settle(ctx, charge(rule, "alice", "second", now, 1))
	require.NoError(t, err)
	require.Equal(t, "no_rule", got)
	require.NoError(t, s.Write(ctx, rule))
}
func TestLatestRuleAndResetWithLateSettlement(t *testing.T) {
	ctx := context.Background()
	s, _, now, rule := quotaStore(t)
	apply := func(c Submission, want string) {
		t.Helper()
		got, err := s.Settle(ctx, c)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	used := func(user string, started, want int64) {
		t.Helper()
		u, err := s.Usage(ctx, rule.Service, rule.APIKeyHash, user, started, true)
		require.NoError(t, err)
		require.Equal(t, want, u.Used)
	}
	original := charge(rule, "alice", "original", now, 7)
	apply(original, "applied")
	apply(charge(rule, "bob", "bob", now, 3), "applied")
	apply(charge(rule, "alice", "yesterday", now-86400000, 5), "applied")
	rule.Periods[0].MaxTokens = 20
	require.NoError(t, s.Write(ctx, rule))
	used("alice", now, 7)
	require.NoError(t, s.Reset(ctx, rule.Service, rule.APIKeyHash, "alice"))
	used("alice", now, 0)
	used("alice", now-86400000, 0)
	used("bob", now, 3)
	apply(original, "already_applied")
	apply(charge(rule, "alice", "late", now-1000, 4), "applied")
	used("alice", now, 4)
	require.NoError(t, s.Reset(ctx, rule.Service, rule.APIKeyHash, ""))
	used("alice", now, 0)
	used("bob", now, 0)
	apply(original, "already_applied")
	// No history: an older request is resolved against the latest time table.
	rule.Periods = []q.Period{{Start: "08:00", End: "18:00", MaxTokens: 30}}
	require.NoError(t, s.Write(ctx, rule))
	apply(charge(rule, "alice", "new-schedule", now, 6), "applied")
	used("alice", now, 6)
	rule.Enabled = false
	require.NoError(t, s.Write(ctx, rule))
	apply(charge(rule, "alice", "disabled", now, 2), "no_rule")
	rule.Enabled = true
	require.NoError(t, s.Write(ctx, rule))
	used("alice", now, 6)
	require.NoError(t, s.Delete(ctx, rule.Service, rule.APIKeyHash))
	_, err := s.Get(ctx, q.Digest(rule.Service, rule.APIKeyHash))
	require.ErrorIs(t, err, ErrNotFound)
	apply(charge(rule, "alice", "deleted", now, 2), "no_rule")
	require.NoError(t, s.Write(ctx, rule))
	used("alice", now, 0)
	apply(original, "already_applied")
	apply(charge(rule, "alice", "late-after-recreate", now-1000, 2), "applied")
	used("alice", now, 2)
}
func TestWrongTypesAndNoOldLedger(t *testing.T) {
	ctx := context.Background()
	s, memory, now, rule := quotaStore(t)
	require.NoError(t, memory.Set("rl:tq:v1:{tq}:rule:legacy:head", "1"))
	rules, _, err := s.List(ctx, 0, 100)
	require.NoError(t, err)
	require.Len(t, rules, 1)
	id := q.Digest(rule.Service, rule.APIKeyHash)
	memory.HSet(s.usedKey(id), usageField("alice", now), "unused")
	memory.Del(s.usedKey(id))
	require.NoError(t, memory.Set(s.usedKey(id), "wrong-type"))
	_, err = s.Usage(ctx, rule.Service, rule.APIKeyHash, "alice", now, true)
	require.Error(t, err)
	_, err = s.Settle(ctx, charge(rule, "alice", "broken", now, 1))
	require.Error(t, err)
	require.False(t, memory.Exists(s.prefix+"seen:broken"))
	memory.Del(s.ruleKey(id))
	require.True(t, errors.Is(s.Reset(ctx, rule.Service, rule.APIKeyHash, ""), ErrNotFound))
}

func TestOpenFromEnvRedisAuth(t *testing.T) {
	for _, username := range []string{"", "gateway"} {
		t.Run("username="+username, func(t *testing.T) {
			server := miniredis.RunT(t)
			if username == "" {
				server.RequireAuth("synthetic")
			} else {
				server.RequireUserAuth(username, "synthetic")
			}
			t.Setenv("TOKEN_QUOTA_REDIS_ADDR", server.Addr())
			t.Setenv("REDIS_USERNAME", username)
			t.Setenv("REDIS_PASSWORD", "synthetic")
			store, closeStore := OpenFromEnv()
			t.Cleanup(closeStore)
			require.NoError(t, store.client.Ping(t.Context()).Err())
		})
	}
}
