package upstreamservice

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestPoolCluster(t *testing.T) {
	const valid = "outbound|8080||llm-token-stats-pool-a.test.svc.cluster.local"
	identity, err := structpb.NewStruct(map[string]any{"upstream_service": "test/llm-token-stats-pool-a", "upstream_port": 8080})
	if err != nil {
		t.Fatal(err)
	}
	wire, err := proto.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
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
		{string(wire), nil, valid},
		{string(wire[:len(wire)-1]), nil, ""},
		{`{"upstream_service":"test/llm-token-stats-pool-a","upstream_port":8080}`, nil, valid},
		{`{"upstream_service":"test/model","upstream_port":65536}`, nil, ""},
		{`{"upstream_service":"model","upstream_port":8080}`, nil, ""},
		{`{"upstream_service":"test/model"}`, nil, ""},
		{`{"upstream_port":8080}`, nil, ""},
		{`{`, nil, ""},
		{valid, nil, valid}, {valid, errors.New("unavailable"), ""}, {"not-a-cluster", nil, ""},
	} {
		got := PoolCluster(len(tc.value), func() ([]byte, error) { return []byte(tc.value), tc.err })
		if got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}
