package observation

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	pb "github.com/Fangyan33/llm-token-stats/gen/observation/v1"
	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRejectionToDorisBatch(t *testing.T) {
	now := time.Now()
	out := &sink{}
	s := &Server{
		Cfg: config.Observer{ProducerID: "observer", ClusterName: "cluster", DeploymentEnvironment: "stg",
			ParserBudget: 16384, AcceptedConfigs: []string{"collection-v1"}},
		Sink: out, Health: &health.State{},
	}
	r := &pb.Rejection{
		StartedMs: now.UnixMilli() - 10, FinishedMs: now.UnixMilli(), Authority: "pool.test:8080",
		XRequestId: "req-42", GatewayInstanceId: "ns/pod", UpstreamCluster: "outbound|8080||model.ns.svc.cluster.local",
		PoolServiceId: "svc", PoolProviderId: "provider", PoolProviderName: "platform",
	}
	for _, code := range []uint32{400, 401, 403, 429, 503, 599} {
		r.HttpStatus = code
		if _, err := s.ReportRejection(context.Background(), r); err != nil {
			t.Fatal(err)
		}
		if len(out.es) != 2 || s.bytes.Load() != 0 {
			t.Fatal("unbalanced rejection")
		}
		start, response := out.es[0], out.es[1]
		out.es = nil
		if start.ObservationID == "" || start.ObservationID != response.ObservationID ||
			start.RequestStartedAtMs != r.StartedMs || response.RequestStartedAtMs != r.StartedMs ||
			start.RequestFinishedAtMs != nil || start.ObservationEndedAtMs != nil || start.TerminalObserved ||
			response.RequestFinishedAtMs == nil || *response.RequestFinishedAtMs != r.FinishedMs || !response.TerminalObserved {
			t.Fatalf("%d: inconsistent rejection pair", code)
		}
		checkRejectionRow(t, s, now, start, "request_started", ":start", "not_applicable", nil)
		checkRejectionRow(t, s, now, response, "usage_observed", ":usage", "unknown", float64(code))
	}
	for _, code := range []uint32{0, 200, 399, 600} {
		r.HttpStatus = code
		if _, err := s.ReportRejection(context.Background(), r); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%d: %v", code, err)
		}
	}
	r.HttpStatus = 429
	s.Cfg.ParserBudget = 1
	if _, err := s.ReportRejection(context.Background(), r); status.Code(err) != codes.ResourceExhausted || len(out.es) != 0 {
		t.Fatal(err)
	}
}

func checkRejectionRow(t *testing.T, s *Server, now time.Time, e *events.Event, kind, suffix, usage string, httpStatus any) {
	t.Helper()
	raw, err := events.Canonical(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range []string{"", "1234567890abcdef1234567890abcdef"} {
		b, err := consumer.FreezeIngest(context.Background(), []consumer.IngestRecord{{ID: 1, At: now, Topic: "metering", Key: []byte(e.ObservationID), Value: raw}}, source, config.Consumer{Bytes: 32768, AcceptedConfigs: s.Cfg.AcceptedConfigs}, now)
		if err != nil || len(b.Raw) != 1 {
			t.Fatalf("ingest failed %v, %v", err, b)
		}
		// Inspect the serialized Stream Load row, including typed nil token pointers.
		var row map[string]any
		if err := json.Unmarshal(b.Loads["events_raw"], &row); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"event_type": kind, "event_id": e.ObservationID + suffix, "usage_status": usage,
			"http_status": httpStatus, "service_name": "ns/model", "service_id": "svc",
			"request_host": "pool.test", "x_request_id": "req-42", "usage_eligible": float64(0),
			"input_tokens": nil, "output_tokens": nil, "user_id": nil, "api_key_id": nil, "customer_id": nil,
		}
		for key, expected := range want {
			if actual, ok := row[key]; !ok || actual != expected {
				t.Fatalf("%s: incorrect %s", kind, key)
			}
		}
		if e.QuotaCharge != nil {
			t.Fatal("unexpected charge")
		}
	}
}
