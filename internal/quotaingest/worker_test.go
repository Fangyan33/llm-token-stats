package quotaingest

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestMakeupRedisFailureIsCounted(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	defer client.Close()
	// No ready flag: a confirmed batch cannot debit this Redis ledger.
	store := tokenquota.NewStore(client, "rl:")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	state := &health.State{}
	jobs := make(chan tokenquota.Submission, 1)
	confirmed := ConfirmedBatch(state, jobs)
	go RunMakeup(ctx, store, jobs, state)
	confirmed([]*events.Event{{ObservationID: "observation", QuotaCharge: &q.Charge{Resolution: "pending_rule"}}})
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		response := httptest.NewRecorder()
		state.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
		if strings.Contains(response.Body.String(), "metering_quota_makeup_failures_total 1\n") {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("failed debit did not increment the Prometheus counter")
}

func TestConfirmedBatchReportsOnlyDroppedQuotaJobs(t *testing.T) {
	state := &health.State{}
	jobs := make(chan tokenquota.Submission, 1)
	confirmed := ConfirmedBatch(state, jobs)
	event := &events.Event{ObservationID: "observation", RequestStartedAtMs: 100, QuotaCharge: &q.Charge{Input: 7}}
	confirmed([]*events.Event{{}, event, event})
	if job := <-jobs; job.ID != event.ObservationID || job.Charge.Input != 7 || job.StartedMS != 100 {
		t.Fatalf("wrong confirmed job: %+v", job)
	}
	response := httptest.NewRecorder()
	state.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(response.Body.String(), "metering_quota_makeup_failures_total 1\n") {
		t.Fatalf("missing failure counter: %s", response.Body)
	}
}
