//go:build integration

// These tests write synthetic data only inside an isolated Kubernetes namespace.
package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/doris"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/ingestworker"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/internal/producer"
	"github.com/Fangyan33/llm-token-stats/pkg/observationwire"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const dsn = "root@tcp(llm-token-stats-doris:9030)/metering_development?timeout=10s&readTimeout=5s&writeTimeout=5s&interpolateParams=true&time_zone=%27Asia%2FShanghai%27"

func uuid(t *testing.T) string {
	t.Helper()
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
func database(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Ping(); err != nil {
		t.Fatalf("run make k8s-test: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}
func eventually(t *testing.T, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		if f() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("local collection condition did not become true within 45s")
}
func kafka(t *testing.T) *kgo.Client {
	t.Helper()
	c, err := kgo.NewClient(kgo.SeedBrokers("llm-token-stats-kafka:9092"), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.DisableIdempotentWrite(), kgo.RecordRetries(1), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}
func publish(t *testing.T, c *kgo.Client, topic string, part int32, key string, b []byte) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r := &kgo.Record{Topic: topic, Partition: part, Key: []byte(key), Value: b}
	if err := c.ProduceSync(ctx, r).FirstErr(); err != nil {
		t.Fatal(err)
	}
	return r.Offset
}
func TestCollectionEndToEnd(t *testing.T) {
	db := database(t)
	cl := kafka(t)
	for _, tc := range []struct {
		name, testCase string
		stream         bool
	}{
		{"json", "", false},
		{"sse", "", true},
		{"unknown", "missing_usage", true},
		{"multiple_usage", "multiple_usage", true},
		{"missing_done", "missing_done", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			xid := uuid(t)
			body := map[string]any{"model": "fixture", "messages": []any{map[string]any{"role": "user", "content": "synthetic fixture"}}, "stream": tc.stream}
			if tc.testCase != "" {
				body["test_case"] = tc.testCase
			}
			b, _ := json.Marshal(body)
			req, _ := http.NewRequest("POST", "http://llm-token-stats-e2e-gateway:8080/v1/chat/completions", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("x-request-id", xid)
			req.Header.Set("Authorization", "Bearer synthetic-sentinel-key")
			req.Host = "model.example.invalid"
			res, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			out, err := io.ReadAll(io.LimitReader(res.Body, 262144))
			res.Body.Close()
			if err != nil || res.StatusCode != 200 {
				t.Fatalf("business response: status=%d err=%v", res.StatusCode, err)
			}
			incomplete := tc.testCase == "missing_done"
			if tc.stream && bytes.Contains(out, []byte("data: [DONE]")) != !incomplete {
				t.Fatal("unexpected SSE end marker")
			}
			if len(res.Header.Values("x-metering-request-id")) != 0 {
				t.Fatal("observation ID leaked into response headers")
			}
			var id, raw, status, observation string
			var part int32
			var eligible int
			var input, output sql.NullInt64
			eventually(t, func() bool {
				return db.QueryRow("SELECT observation_id,event_json,kafka_partition,usage_status,observation_status,usage_eligible,input_tokens,output_tokens FROM metering_development.events_raw WHERE x_request_id=? AND event_type='usage_observed'", xid).Scan(&id, &raw, &part, &status, &observation, &eligible, &input, &output) == nil
			})
			var event events.Event
			if err = json.Unmarshal([]byte(raw), &event); err != nil || event.RouteName != "unknown" {
				t.Fatal("unnamed Envoy route must be recorded as unknown")
			}
			if event.GatewayInstanceID != os.Getenv("METERING_TEST_NAMESPACE")+"/llm-token-stats-e2e-gateway" {
				t.Fatalf("runtime gateway identity = %q", event.GatewayInstanceID)
			}
			if event.MappingStatus != "lookup_not_implemented" || event.CustomerMappingStatus != "lookup_not_implemented" || event.IdentityStatus != "invalid" || event.ServiceID != nil || event.ProviderID != nil || event.ApiKeyID == nil || *event.ApiKeyID != "1aa374ac18d36c5ca545318b4bc3e355403daa1eb2025f3caa4163affc36f86c" || event.CustomerID != nil || strings.Contains(raw, "synthetic-sentinel-key") {
				t.Fatal("unsafe or fabricated mapping")
			}
			wantObservation, wantOutcome, wantEligible := "complete", "response_complete", 1
			if incomplete {
				wantObservation, wantOutcome, wantEligible = "partial", "stream_incomplete", 0
			}
			if observation != wantObservation || event.BusinessOutcome == nil || *event.BusinessOutcome != wantOutcome ||
				events.Has(event.AnomalyCodes, "protocol_incomplete") != incomplete ||
				events.Has(event.AnomalyCodes, "usage_conflict") {
				t.Fatalf("unexpected SSE status: observation=%s event=%s", observation, raw)
			}
			if tc.testCase == "missing_usage" {
				if status != "unknown" || eligible != 0 || input.Valid || output.Valid {
					t.Fatal("unknown usage became zero or eligible")
				}
			} else if status != "known" || eligible != wantEligible || input.Int64 != 10 || output.Int64 != 4 {
				t.Fatal("reported usage mismatch")
			}
			var count int
			if err = db.QueryRow("SELECT COUNT(*) FROM metering_development.events_raw WHERE observation_id=?", id).Scan(&count); err != nil || count != 2 {
				t.Fatalf("event count=%d err=%v", count, err)
			}
			offset := publish(t, cl, "llm-metering-development", part, id, []byte(raw))
			eventually(t, func() bool {
				var n int
				return db.QueryRow("SELECT COUNT(*) FROM metering_development.consumer_batch_receipts WHERE kafka_topic='llm-metering-development' AND kafka_partition=? AND first_offset<=? AND next_offset>?", part, offset, offset).Scan(&n) == nil && n > 0
			})
			if err = db.QueryRow("SELECT COUNT(*) FROM metering_development.events_raw WHERE observation_id=?", id).Scan(&count); err != nil || count != 2 {
				t.Fatal("identical replay was not deduplicated")
			}
			if tc.name == "json" {
				var e events.Event
				json.Unmarshal([]byte(raw), &e)
				e.ProducerID = "synthetic-variant"
				variant, _ := events.Canonical(&e)
				publish(t, cl, "llm-metering-development", part, id, variant)
				eventually(t, func() bool {
					var n int
					return db.QueryRow("SELECT COUNT(*) FROM metering_development.request_conflict_ids WHERE observation_id=?", id).Scan(&n) == nil && n == 1
				})
				if err = db.QueryRow("SELECT has_conflict FROM metering_development.requests WHERE observation_id=?", id).Scan(&count); err != nil || count != 1 {
					t.Fatal("conflict leaked into valid request projection")
				}
				eventually(t, func() bool {
					var n int
					return db.QueryRow("SELECT COUNT(*) FROM metering_development.summary_dirty_notifications WHERE reason='CONFLICT' AND kafka_partition=?", part).Scan(&n) == nil && n > 0
				})
			}
		})
	}
	t.Run("ignored_methods_and_paths", func(t *testing.T) {
		before := gatewaySelectedRequests(t)
		ids := []string{}
		for _, tc := range []struct{ method, path string }{
			{"GET", "/v1/chat/completions"}, {"HEAD", "/v1/chat/completions"},
			{"OPTIONS", "/v1/chat/completions"}, {"PUT", "/v1/chat/completions"},
			{"POST", "/v1/embeddings"}, {"POST", "/v1/chat/completions/"},
			{"POST", "/v1/chat/completions/extra"}, {"GET", "/healthz"},
		} {
			id := uuid(t)
			ids = append(ids, id)
			req, _ := http.NewRequest(tc.method, "http://llm-token-stats-e2e-gateway:8080"+tc.path, strings.NewReader(`{"model":"fixture","stream":false}`))
			req.Host = "model.example.invalid"
			req.Header.Set("content-type", "application/json")
			req.Header.Set("x-request-id", id)
			res, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
		}
		if after := gatewaySelectedRequests(t); after != before {
			t.Fatalf("ignored request selected: before=%d after=%d", before, after)
		}
		var count int
		where := "'" + strings.Join(ids, "','") + "'"
		if err := db.QueryRow("SELECT COUNT(*) FROM metering_development.events_raw WHERE x_request_id IN (" + where + ")").Scan(&count); err != nil || count != 0 {
			t.Fatal("non-whitelisted request generated events")
		}
	})
}

func gatewaySelectedRequests(t *testing.T) uint64 {
	t.Helper()
	res, err := (&http.Client{Timeout: 5 * time.Second}).Get("http://llm-token-stats-e2e-gateway:9901/stats?filter=metering_requests_selected_total")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 65536))
	if err != nil || res.StatusCode != 200 {
		t.Fatal("cannot read gateway selected counter")
	}
	var total uint64
	found := false
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && strings.HasSuffix(fields[0], "metering_requests_selected_total:") {
			n, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			total += n
			found = true
		}
	}
	if !found {
		t.Fatal("gateway selected counter missing")
	}
	return total
}
func eventsUUID(s string) bool { return observationwire.UUID(s) }

func localStore(t *testing.T, target string) *doris.Store {
	t.Helper()
	t.Setenv("METERING_TEST_DSN", dsn)
	s, err := doris.New(config.Doris{FE: target, DSNEnv: "METERING_TEST_DSN", Database: "metering_development"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.DB.Close() })
	return s
}
func TestStreamLoadConfirmationLoss(t *testing.T) {
	var calls atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(out http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(io.LimitReader(r.Body, 32768))
		if err != nil {
			t.Error(err)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://llm-token-stats-doris:8040"+r.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			t.Error(err)
			return
		}
		req.Header = r.Header.Clone()
		res, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
		if err != nil {
			t.Error(err)
			return
		}
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
		conn, _, err := out.(http.Hijacker).Hijack()
		if err == nil {
			conn.Close()
		}
	}))
	defer proxy.Close()
	s := localStore(t, proxy.URL)
	var logs bytes.Buffer
	logger := logging.New("consumer", &logs, slog.LevelInfo)
	defer logger.Close()
	restore := logging.SetDefault(logger)
	defer restore()
	id := uuid(t)
	rows := []map[string]any{{"group_id": "test-confirmation-" + id, "kafka_topic": "llm-metering-development", "kafka_partition": 0, "origin_id": events.Hash([]byte(id)), "initial_offset": 0, "created_at": consumer.Stamp(time.Now())}}
	body := consumer.EncodeRows(rows)
	label := "test_confirmation_" + events.Hash(body)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := s.Load(ctx, "consumer_partition_origins", label, body, rows); err != nil {
		t.Fatal(err)
	}
	if err := s.Load(ctx, "consumer_partition_origins", label, body, rows); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("visible label was sent %d times", calls.Load())
	}
	if !logger.Flush(ctx) {
		t.Fatal("log flush timed out")
	}
	if strings.Contains(logs.String(), "event=doris_sql_failed") || !strings.Contains(logs.String(), "event=doris_stream_load_failed") {
		t.Fatal("normal missing transaction was logged as an outage, or lost HTTP failure diagnostic", logs.String())
	}
}

func TestUnknownSchemaPausesPartition(t *testing.T) {
	db := database(t)
	cl := kafka(t)
	id := uuid(t)
	topic := "metering-schema-test-" + id
	group := "schema-test-" + id
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	resp, err := req.RequestWith(ctx, cl)
	cancel()
	if err != nil || len(resp.Topics) != 1 || resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("create local test topic: %v", err)
	}
	s := localStore(t, "http://llm-token-stats-doris:8040")
	c := config.Config{Kafka: config.Kafka{Brokers: []string{"llm-token-stats-kafka:9092"}, Topic: topic}, Consumer: config.Consumer{Group: group, AcceptedConfigs: []string{"collection-v1"}}, Doris: s.Cfg}
	if err = c.ConsumerDefaults(); err != nil {
		t.Fatal(err)
	}
	h := &health.State{}
	worker, err := ingestworker.New(c, s, h)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { worker.Run(runCtx); close(done) }()
	defer func() { stop(); <-done }()
	eventually(t, func() bool { return h.Ready.Load() })
	publish(t, cl, topic, 0, "synthetic", []byte(`{}`))
	eventually(t, func() bool {
		var n int
		return db.QueryRow("SELECT COUNT(*) FROM metering_development.consumer_batch_receipts WHERE kafka_topic=? AND next_offset=1", topic).Scan(&n) == nil && n == 1
	})
	// The version sentinel is deliberately sent after the preceding batch commits.
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	fetch := kmsg.NewPtrOffsetFetchRequest()
	fetch.Group = group
	fetch.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{0}}}
	eventually(t, func() bool {
		r, e := fetch.RequestWith(ctx, cl)
		return e == nil && len(r.Topics) > 0 && r.Topics[0].Partitions[0].Offset == 1
	})
	cancel()
	publish(t, cl, topic, 0, "synthetic", []byte(`{"schema_version":3}`))
	eventually(t, func() bool { return !h.Ready.Load() })
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := fetch.RequestWith(ctx, cl)
	if err != nil || len(r.Topics) == 0 || r.Topics[0].Partitions[0].Offset != 1 {
		t.Fatal("unknown version advanced committed offset")
	}
}

func TestProducerBlackholeIsBounded(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	closed := make(chan struct{})
	defer close(closed)
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() { <-closed; c.Close() }()
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := &health.State{}
	// Saturate an explicitly configured small queue; production defaults can
	// increase without silently removing this overload/fail-open assertion.
	p, err := producer.New(ctx, config.Kafka{SpoolDir: t.TempDir(), Brokers: []string{l.Addr().String()}, Topic: "llm-metering-development", ProducerMaxRecords: 256, ProducerMaxBytes: 4 << 20, ProducerDeliveryMS: 2000, ProducerWatchdogMS: 3000}, h, func() { t.Error("producer failed to close within watchdog budget") })
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	e := &events.Event{ObservationID: uuid(t)}
	start := time.Now()
	for i := 0; i < 1024; i++ {
		p.Emit(e)
	}
	if time.Since(start) > time.Second {
		t.Fatal("Emit blocked on blackhole")
	}
	eventually(t, func() bool {
		r := httptest.NewRecorder()
		h.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
		s := r.Body.String()
		return strings.Contains(s, "producer_dropped_total") && (strings.Contains(s, "producer_timeout_total") || strings.Contains(s, "producer_watchdog_total"))
	})
}

type stalledBody struct {
	first, tail []byte
	wait        bool
}

func (r *stalledBody) Read(b []byte) (int, error) {
	if len(r.first) > 0 {
		n := copy(b, r.first)
		r.first = r.first[n:]
		return n, nil
	}
	if !r.wait {
		r.wait = true
		time.Sleep(650 * time.Millisecond)
	}
	if len(r.tail) > 0 {
		n := copy(b, r.tail)
		r.tail = r.tail[n:]
		return n, nil
	}
	return 0, io.EOF
}
func TestHTTPRequestPassthroughBoundariesAndSlowUpload(t *testing.T) {
	db := database(t)
	prefix, suffix := `{"stream":false,"messages":[{"content":"`, `"}]}`
	for _, tc := range []struct {
		name   string
		size   int
		slow   bool
		stream bool
	}{{"boundary", 262144, false, false}, {"over_limit", 262145, false, false}, {"one_megabyte", 1 << 20, false, false}, {"slow_upload", 128, true, false}, {"slow_response_without_id_header", 128, false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(prefix + strings.Repeat("x", tc.size-len(prefix)-len(suffix)) + suffix)
			if tc.stream {
				body = []byte(`{"model":"fixture","stream":true,"stream_options":{"include_usage":true},"test_case":"slow_response","messages":[]}`)
			}
			var reader io.Reader = bytes.NewReader(body)
			if tc.slow {
				reader = &stalledBody{first: body[:40], tail: body[40:]}
			}
			xid := uuid(t)
			req, _ := http.NewRequest("POST", "http://llm-token-stats-e2e-gateway:8080/v1/chat/completions", reader)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("x-request-id", xid)
			req.Header.Set("Authorization", "Bearer synthetic-sentinel-key")
			req.Host = "model.example.invalid"
			res, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
			if res.StatusCode != 200 || res.Header.Get("x-test-body-sha256") != events.Hash(body) {
				t.Fatalf("body changed or failed: status=%d", res.StatusCode)
			}
			if tc.stream {
				if res.Header.Get("x-metering-request-id") != "" {
					t.Fatal("observation injected a response ID")
				}
				eventually(t, func() bool {
					var n int
					return db.QueryRow("SELECT COUNT(*) FROM metering_development.events_raw WHERE x_request_id=?", xid).Scan(&n) == nil && n == 2
				})
			}
			if tc.slow {
				eventually(t, func() bool {
					var status string
					var input sql.NullInt64
					var terminal, eligible int
					return db.QueryRow("SELECT observation_status,input_tokens,terminal_observed,usage_eligible FROM metering_development.events_raw WHERE x_request_id=? AND event_type='usage_observed'", xid).Scan(&status, &input, &terminal, &eligible) == nil && status == "complete" && input.Valid && input.Int64 == 10 && terminal == 1 && eligible == 1
				})
			}
		})
	}
}
