package quotaingest

import (
	"context"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
)

func RunRealtime(ctx context.Context, s *tokenquota.Store, jobs <-chan tokenquota.Submission, state *health.State) {
	const failure = "quota_realtime_debit_failures"
	state.AddCount(failure, 0)
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-jobs:
			request, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			status, err := s.Settle(request, job)
			cancel()
			if err != nil || (status != "no_rule" && status != "applied" && status != "already_applied") {
				state.Count(failure)
				logging.Failure("quota_realtime_debit_failed", "quota_realtime", err, "result", status)
			}
		}
	}
}
