//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sort"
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
	"github.com/go-sql-driver/mysql"
	"github.com/twmb/franz-go/pkg/kgo"
)

type maintenanceTransport struct {
	base  http.RoundTripper
	ids   []string
	calls atomic.Int64
}

func (r *maintenanceTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/_stream_load") && !strings.Contains(req.URL.Path, "/events_raw/") {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		req.Body.Close()
		req.Body = io.NopCloser(bytes.NewReader(body))
		for _, id := range r.ids {
			if bytes.Contains(body, []byte(id)) {
				r.calls.Add(1)
				break
			}
		}
	}
	return r.base.RoundTrip(req)
}

func TestConsumerMaintenanceDeduplication(t *testing.T) {
	cl := kafka(t)
	topic, group := batchingTopic(t, cl)
	// Other consumers audit the whole database. Isolate this fixture so they
	// cannot repair it before this test counts the actual Stream Load requests.
	admin := database(t)
	databaseName := "metering_maintenance_" + strings.ReplaceAll(uuid(t), "-", "")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+databaseName); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if _, err := admin.ExecContext(cleanup, "DROP DATABASE "+databaseName); err != nil {
			t.Error("clean maintenance fixture database", err)
		}
	})
	for _, table := range []string{"events_raw", "ingest_rejections", "request_conflict_ids", "summary_dirty_notifications", "consumer_batch_receipts", "consumer_partition_origins", "consumer_partition_gaps"} {
		if _, err := admin.ExecContext(ctx, "CREATE TABLE "+databaseName+"."+table+" LIKE metering_development."+table); err != nil {
			t.Fatal(err)
		}
	}
	connection, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	connection.DBName = databaseName
	t.Setenv("MAINTENANCE_TEST_DSN", connection.FormatDSN())
	s, err := doris.New(config.Doris{Database: databaseName, DSNEnv: "MAINTENANCE_TEST_DSN", FE: "http://llm-token-stats-doris:8040", AllowedHosts: []string{"llm-token-stats-doris:8040"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.DB.Close(); s.HTTP.CloseIdleConnections() })
	cfg := config.Config{Kafka: config.Kafka{Brokers: []string{"llm-token-stats-kafka:9092"}, Topic: topic}, Consumer: config.Consumer{Group: group, AcceptedConfigs: []string{"collection-v1"}}, Doris: s.Cfg}
	if err := cfg.ConsumerDefaults(); err != nil {
		t.Fatal(err)
	}
	// Cross three Evidence query groups. Only the first mark is seeded;
	// the remaining marks and all notes must be coalesced by table.
	const conflicts = 260
	var records []*kgo.Record
	var ids []string
	for i := 0; i < conflicts; i++ {
		body, id := syntheticBatchUsage(t)
		var e events.Event
		if err := json.Unmarshal(body, &e); err != nil {
			t.Fatal(err)
		}
		e.ProducerID = "maintenance-variant"
		variant, err := events.Canonical(&e)
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range [][]byte{body, variant} {
			records = append(records, &kgo.Record{Topic: topic, Partition: 0, Offset: int64(len(records)), Timestamp: time.Now(), Key: []byte(id), Value: value})
		}
		ids = append(ids, id)
	}
	b, err := consumer.Freeze(records, cfg.Consumer, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	load := func(table, label string, body []byte, rows []map[string]any) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		if err := s.Load(ctx, table, label, body, rows); err != nil {
			t.Fatal(err)
		}
	}
	load("events_raw", consumer.Label("events_raw", b, b.Loads["events_raw"]), b.Loads["events_raw"], b.Raw)
	// Reproduce a process stopping between a conflict mark and its note.
	mark := []map[string]any{{"observation_id": ids[0], "detected_at": consumer.Stamp(time.Now())}}
	load("request_conflict_ids", "maintenance_fixture_"+ids[0], consumer.EncodeRows(mark), mark)
	var notes []map[string]any
	watched := append([]string(nil), ids...)
	for i := range ids {
		date := b.Raw[2*i]["request_date"].(string)
		hs := []string{events.Tuple([]any{ids[i], b.Raw[2*i]["payload_hash"]}), events.Tuple([]any{ids[i], b.Raw[2*i+1]["payload_hash"]})}
		sort.Strings(hs)
		noteID := events.Tuple([]any{1, date, "REPAIR", events.Tuple(hs)})
		notes = append(notes, map[string]any{"stat_date": date, "notification_id": noteID})
		watched = append(watched, noteID)
	}
	capture := &maintenanceTransport{base: http.DefaultTransport, ids: watched}
	s.HTTP.Transport = capture
	run := func() {
		h := &health.State{}
		w, err := ingestworker.New(cfg, s, h)
		if err != nil {
			t.Fatal(err)
		}
		runCtx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); w.Run(runCtx) }()
		defer func() { stop(); <-done }()
		eventually(t, func() bool { return h.Ready.Load() })
	}
	run()
	if capture.calls.Load() != 2 {
		t.Fatalf("260 conflicts should coalesce into 2 auxiliary Stream Loads: %d", capture.calls.Load())
	}
	missing, err := s.MissingRows(t.Context(), "summary_dirty_notifications", notes)
	if err != nil || len(missing) != 0 {
		t.Fatal("notifications not visible", missing, err)
	}
	// Restarting re-runs the audit and must not emit either auxiliary load.
	run()
	if capture.calls.Load() != 2 {
		t.Fatalf("restart repeated confirmed facts: %d", capture.calls.Load())
	}
	// Another variant of an already marked observation needs a new note.
	var changed events.Event
	if err := json.Unmarshal(records[0].Value, &changed); err != nil {
		t.Fatal(err)
	}
	changed.ProducerID = "maintenance-new-evidence"
	value, err := events.Canonical(&changed)
	if err != nil {
		t.Fatal(err)
	}
	extra, err := consumer.Freeze([]*kgo.Record{{Topic: topic, Partition: 0, Offset: int64(len(records)), Timestamp: time.Now(), Key: records[0].Key, Value: value}}, cfg.Consumer, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	load("events_raw", consumer.Label("events_raw", extra, extra.Loads["events_raw"]), extra.Loads["events_raw"], extra.Raw)
	hs := []string{events.Tuple([]any{ids[0], b.Raw[0]["payload_hash"]}), events.Tuple([]any{ids[0], b.Raw[1]["payload_hash"]}), events.Tuple([]any{ids[0], extra.Raw[0]["payload_hash"]})}
	sort.Strings(hs)
	newNote := events.Tuple([]any{1, extra.Raw[0]["request_date"], "REPAIR", events.Tuple(hs)})
	capture.ids = append(capture.ids, newNote)
	run()
	if capture.calls.Load() != 3 {
		t.Fatalf("new evidence should add exactly one notification load: %d", capture.calls.Load())
	}
	missing, err = s.MissingRows(t.Context(), "summary_dirty_notifications", []map[string]any{{"stat_date": extra.Raw[0]["request_date"], "notification_id": newNote}})
	if err != nil || len(missing) != 0 {
		t.Fatal("new evidence notification missing", missing, err)
	}
	t.Log("260 conflicts coalesced into 2 auxiliary Stream Loads; restart audit added 0; changed evidence added 1")
}
