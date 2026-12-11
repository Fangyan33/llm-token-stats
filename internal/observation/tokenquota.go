package observation

import (
	"math"

	"github.com/Fangyan33/llm-token-stats/internal/events"
	quota "github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
)

func (o *observation) freezeQuotaUsage() {
	if o.quotaIdentity == nil || o.quotaCharge != nil {
		return
	}
	usage := o.p.Usage
	if usage == nil || usage.InputTokens.Value == nil || usage.OutputTokens.Value == nil ||
		usage.InputTokens.Source != "reported" || usage.OutputTokens.Source != "reported" {
		return
	}
	if _, conflict := events.Status(usage); conflict {
		return
	}
	input, output := *usage.InputTokens.Value, *usage.OutputTokens.Value
	if input < 0 || output < 0 || input > math.MaxInt64-output {
		return
	}
	c := *o.quotaIdentity
	c.Input, c.Output = input, output
	select {
	case r := <-o.quotaResolution:
		o.quotaResolution = nil
		if r.Err == nil {
			if !r.Matched {
				o.quotaIdentity = nil
				return
			}
			c = c.Resolve(q.Window{Revision: r.Charge.Revision, StartMS: r.Charge.StartMS, EndMS: r.Charge.EndMS}, o.e.RequestStartedAtMs)
		}
	default:
	}
	o.quotaCharge = &c
	select {
	case o.s.QuotaQueue <- quota.Submission{ID: o.e.ObservationID, StartedMS: o.e.RequestStartedAtMs, Charge: c}:
	default:
		o.s.Health.Count("quota_realtime_queue_dropped")
	}
}

func pendingQuota(service, hash, user string) *q.Charge {
	return &q.Charge{Service: service, APIKeyHash: hash, UserID: user, Resolution: "pending_rule"}
}
