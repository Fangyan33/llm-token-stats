package upstreamservice

import (
	"errors"
	"testing"
)

func TestPoolCluster(t *testing.T) {
	const valid = "outbound|8080||llm-token-stats-pool-a.test.svc.cluster.local"
	for _, size := range []int{0, -1, 1025} {
		if PoolCluster(size, nil) != "" {
			t.Fatal("invalid size")
		}
	}
	for _, tc := range []struct {
		value string
		err   error
		want  string
	}{
		{valid, nil, valid}, {valid, errors.New("unavailable"), ""}, {"not-a-cluster", nil, ""},
	} {
		got := PoolCluster(len(tc.value), func() ([]byte, error) { return []byte(tc.value), tc.err })
		if got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}
