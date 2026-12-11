package tokenquota

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
)

func TestRuleAndIdempotentDebit(t *testing.T) {
	ctx := context.Background()
	server := miniredis.RunT(t)
	now := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)
	server.SetTime(now)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	s := NewStore(client, "rl:")
	if _, err := s.Get(ctx, "absent"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("uninitialized ledger: %v", err)
	}
	if err := server.Set(s.prefix+"state", "ready"); err != nil {
		t.Fatal(err)
	}
	key := credentials.HashAPIKey([]byte("key001"))
	rule := q.Rule{Service: "default/service-1", APIKeyHash: key, Enabled: true, Periods: []q.Period{{Start: "09:00", End: "18:00", MaxTokens: 10}}}
	first, err := s.Write(ctx, rule, 0)
	if err != nil || first.Revision != 1 {
		t.Fatalf("create: %+v %v", first, err)
	}
	if _, err = s.Write(ctx, rule, 0); !errors.Is(err, ErrRevision) {
		t.Fatalf("CAS: %v", err)
	}
	c := q.Charge{Service: rule.Service, APIKeyHash: key, UserID: "alice", Input: 9007199254740993, Output: 1, Resolution: "pending_rule"}
	c, matched, err := s.Resolve(ctx, c, now.UnixMilli())
	if err != nil || !matched {
		t.Fatalf("resolve: %t %v", matched, err)
	}
	for _, want := range []string{"applied", "already_applied"} {
		if got, err := s.Debit(ctx, "test-observation", c); err != nil || got != want {
			t.Fatalf("debit: %s %v", got, err)
		}
	}
	c.Output++
	c = c.Resolve(q.Window{Revision: c.Revision, StartMS: c.StartMS, EndMS: c.EndMS}, now.UnixMilli())
	if got, err := s.Debit(ctx, "test-observation", c); err != nil || got != "conflict" {
		t.Fatalf("conflict: %s %v", got, err)
	}
	u, err := s.Usage(ctx, rule.Service, key, "alice", now.UnixMilli(), true)
	if err != nil || u.Used != 9007199254740994 {
		t.Fatalf("alice: %+v %v", u, err)
	}
	u, err = s.Usage(ctx, rule.Service, key, "bob", now.UnixMilli(), true)
	if err != nil || u.Used != 0 || u.Remaining != 10 {
		t.Fatalf("bob: %+v %v", u, err)
	}
}
