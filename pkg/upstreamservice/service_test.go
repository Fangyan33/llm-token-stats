package upstreamservice

import (
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestPoolCluster(t *testing.T) {
	const valid = "outbound|8080||llm-token-stats-pool-a.test.svc.cluster.local"
	identity, err := structpb.NewStruct(map[string]any{"service_name": "test/llm-token-stats-pool-a", "service_port": 8080})
	if err != nil {
		t.Fatal(err)
	}
	wire, err := proto.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{0, -1, 4097} {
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
		{`{"service_name":"test/llm-token-stats-pool-a","service_port":8080}`, nil, valid},
		{`{"service_name":"test/model","service_port":65536}`, nil, ""},
		{`{"service_name":"model","service_port":8080}`, nil, ""},
		{`{"service_name":"test/model"}`, nil, ""},
		{`{"service_port":8080}`, nil, ""},
		{`{`, nil, ""},
		{valid, nil, valid}, {valid, errors.New("unavailable"), ""}, {"not-a-cluster", nil, ""},
	} {
		got := PoolCluster(len(tc.value), func() ([]byte, error) { return []byte(tc.value), tc.err })
		if got != tc.want {
			t.Errorf("got %q, want %q", got, tc.want)
		}
	}
}
