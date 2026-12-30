package observation

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	pb "github.com/Fangyan33/llm-token-stats/gen/observation/v1"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	quota "github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
)

func TestRealtimeQuotaOnly(t *testing.T) {
	for _, mode := range []string{"json", "sse", "queue_full"} {
		t.Run(mode, func(t *testing.T) {
			out := &sink{}
			s := lookupServer(out)
			s.Cfg.ServiceLookup.URI = ""
			jobs := make(chan quota.Submission, 1)
			if mode == "queue_full" {
				jobs <- quota.Submission{}
			}
			s.QuotaQueue = jobs
			st := lookupStart()
			st.UpstreamCluster = events.Ptr("outbound|8080||pool.ai.svc.cluster.local")
			st.QuotaIdentity = &pb.QuotaIdentity{ApiKeyHash: credentials.HashAPIKey(st.ApiKey), UserId: "alice"}
			o, err := s.start(context.Background(), 1, &pb.ObservationFrame{SchemaVersion: 1, FrameSeq: 1, Payload: &pb.ObservationFrame_Start{Start: st}})
			if err != nil {
				t.Fatal(err)
			}
			awaitLookup(t, o.pollLookup)
			content, body := "application/json", `{"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}`
			if mode == "sse" {
				content = "text/event-stream"
				body = "data: " + body + "\n\ndata: [DONE]\n\n"
			}
			headers := &pb.ResponseHeaders{HttpStatus: 200, ContentType: content}
			chunk := &pb.BodyChunk{Direction: pb.Direction_RESPONSE, BodySeq: 1, Data: []byte(body), EndStream: true}
			if reason := o.feed(&pb.ObservationFrame{SchemaVersion: 1, FrameSeq: 2, Payload: &pb.ObservationFrame_ResponseHeaders{ResponseHeaders: headers}}); reason != "" {
				t.Fatal(reason)
			}
			if reason := o.feed(&pb.ObservationFrame{SchemaVersion: 1, FrameSeq: 3, Payload: &pb.ObservationFrame_BodyChunk{BodyChunk: chunk}}); reason != "" {
				t.Fatal(reason)
			}
			select {
			case job := <-jobs:
				if mode == "queue_full" {
					response := httptest.NewRecorder()
					s.Health.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
					if !strings.Contains(response.Body.String(), "metering_quota_realtime_queue_dropped_total 1\n") {
						t.Fatal("missing queue drop counter")
					}
				} else if job.ID != o.e.ObservationID || job.Charge.Input != 3 || job.Charge.Output != 4 {
					t.Fatal("unexpected realtime settlement")
				}
			default:
				t.Fatal("no realtime submission before finalization")
			}
			o.reason = "finalized"
			o.finalize()
			if len(jobs) != 0 || o.e.QuotaCharge != nil {
				t.Fatal("finalization queued another debit or emitted legacy quota data")
			}
		})
	}
}
