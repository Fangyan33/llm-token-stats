package quotaingest

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRealtimeRedisFailureIsCounted(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	server.SetError("ERR unavailable")
	store := tokenquota.NewStore(client, "rl:")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := &health.State{}
	jobs := make(chan tokenquota.Submission, 1)
	go RunRealtime(ctx, store, jobs, state)
	jobs <- tokenquota.Submission{
		ID: "observation", StartedMS: 100,
		Charge: q.Charge{
			Service: "default/model", APIKeyHash: strings.Repeat("a", 64),
			UserID: "alice", Resolution: "pending_rule",
		},
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		response := httptest.NewRecorder()
		state.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		if strings.Contains(response.Body.String(), "metering_quota_realtime_debit_failures_total 1\n") {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("failed debit did not increment the Prometheus counter")
}
