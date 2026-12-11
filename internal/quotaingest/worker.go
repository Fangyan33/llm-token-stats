package quotaingest

import (
	"context"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/logging"
)

func RunRealtime(ctx context.Context, s *tokenquota.Store, jobs <-chan tokenquota.Submission) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-jobs:
			request, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			if job.ResolveOnly != nil {
				charge, matched, err := s.Resolve(request, job.Charge, job.StartedMS)
				job.ResolveOnly <- tokenquota.Resolution{Charge: charge, Matched: matched, Err: err}
				cancel()
				continue
			}
			status, err := s.Settle(request, job)
			cancel()
			if err != nil || (status != "no_rule" && status != "applied" && status != "already_applied") {
				logging.Failure("quota_realtime_debit_failed", "quota_realtime", err, "result", status)
			}
		}
	}
}

const makeupFailure = "quota_makeup_failures"

// ConfirmedBatch copies only the quota envelope into the bounded in-memory queue.
func ConfirmedBatch(state *health.State, jobs chan<- tokenquota.Submission) func([]*events.Event) {
	state.AddCount(makeupFailure, 0)
	return func(batch []*events.Event) {
		for _, event := range batch {
			if event.QuotaCharge == nil {
				continue
			}
			select {
			case jobs <- tokenquota.Submission{ID: event.ObservationID, StartedMS: event.RequestStartedAtMs, Charge: *event.QuotaCharge}:
			default:
				state.Count(makeupFailure)
			}
		}
	}
}

func RunMakeup(ctx context.Context, s *tokenquota.Store, jobs <-chan tokenquota.Submission, state *health.State) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-jobs:
			request, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			status, err := s.Settle(request, job)
			cancel()
			if err != nil || (status != "no_rule" && status != "applied" && status != "already_applied") {
				state.Count(makeupFailure)
			}
		}
	}
}
