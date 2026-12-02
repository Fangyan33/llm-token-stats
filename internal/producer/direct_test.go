package producer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/twmb/franz-go/pkg/kgo"
)

func directFixture(t *testing.T, now time.Time) *kgo.Record {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/collection/usage-known.json")
	if err != nil {
		t.Fatal(err)
	}
	var event events.Event
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	ms := now.UnixMilli()
	event.RequestStartedAtMs = ms - 1201
	event.RequestFinishedAtMs = events.Ptr(ms - 6)
	event.ObservationEndedAtMs = events.Ptr(ms - 1)
	event.EventCreatedAtMs = ms
	canonical, err := events.Canonical(&event)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: "original", Key: []byte(event.ObservationID), Value: canonical}
}

func enqueueTest(t *testing.T, p *Producer, r *kgo.Record) {
	t.Helper()
	p.pendingBytes += int64(len(r.Key) + len(r.Value))
	p.pendingCount++
	p.input <- r
	p.flush()
}

func TestDirectBatchThresholds(t *testing.T) {
	for _, trigger := range []string{"rows", "bytes", "age"} {
		t.Run(trigger, func(t *testing.T) {
			p := testSpool(t, t.TempDir())
			p.cfg.SpoolMaxBytes = 1 << 20
			p.mode = "doris"
			now := time.Now()
			r := directFixture(t, now)
			limits := config.BatchLimits{Rows: 2, Bytes: 1 << 20, FlushMS: 1000}
			if trigger == "bytes" {
				limits.Bytes = len(r.Key) + len(r.Value) + 1
			}
			p.direct = &directWriter{limits: limits}
			enqueueTest(t, p, r)
			got, err := p.nextDirect(context.Background(), now)
			if err != nil || got != nil {
				t.Fatalf("partial batch sent: %v %v", got, err)
			}
			want := 1
			if trigger != "age" {
				enqueueTest(t, p, r)
				if trigger == "rows" {
					want = 2
				}
			} else {
				now = now.Add(2 * time.Second)
			}
			got, err = p.nextDirect(context.Background(), now)
			if err != nil || got == nil || got.Count != want {
				t.Fatalf("batch rows want %d, got %v, error %v", want, got, err)
			}
		})
	}
}

func TestDirectFrozenBatchSurvivesModeSwitch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	now := time.Now()
	r := directFixture(t, now)
	// Start with the schema from the Kafka-only release.
	db, err := sql.Open("sqlite", filepath.Join(dir, "pending.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE pending(id INTEGER PRIMARY KEY AUTOINCREMENT,topic TEXT NOT NULL,k BLOB NOT NULL,v BLOB NOT NULL,size INTEGER NOT NULL,created INTEGER NOT NULL,due INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0)"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("INSERT INTO pending(topic,k,v,size,created,due) VALUES(?,?,?,?,?,?)", r.Topic, r.Key, r.Value, len(r.Key)+len(r.Value), now.UnixMilli(), now.UnixMilli()); err != nil {
		t.Fatal(err)
	}
	db.Close()
	p := testSpool(t, dir)
	p.cfg.SpoolMaxBytes = 1 << 20
	p.mode = "doris"
	p.direct = &directWriter{limits: config.BatchLimits{Rows: 1, Bytes: 4 << 20, FlushMS: 1000}, validation: config.Consumer{AcceptedConfigs: []string{"collection-v1"}}}
	enqueueTest(t, p, r)
	before, err := p.nextDirect(ctx, now)
	if err != nil || before == nil || len(before.Batch.Raw) != 1 {
		t.Fatalf("freeze: %v", err)
	}
	p.db.Close()
	p.lock.Close()

	p = testSpool(t, dir)
	p.cfg.SpoolMaxBytes = 1 << 20
	enqueueTest(t, p, r)
	p.direct = &directWriter{limits: config.BatchLimits{Rows: 5000, Bytes: 32768, FlushMS: 600000}}
	after, err := p.nextDirect(ctx, now.Add(time.Hour))
	if err != nil || after == nil || before.Batch.ID != after.Batch.ID ||
		string(consumer.EncodeRows(before.Batch.Raw)) != string(consumer.EncodeRows(after.Batch.Raw)) {
		t.Fatalf("frozen batch changed after restart: %v", err)
	}
	if err := p.reclaimDirect(after); err != nil {
		t.Fatal(err)
	}
	if p.byTarget["kafka"].count != 2 || p.byTarget["doris"].count != 0 {
		t.Fatal("direct completion reclaimed records from the wrong target")
	}
	if err := p.db.QueryRow("SELECT frozen FROM direct_batch").Scan(new([]byte)); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("frozen batch cleanup was not atomic: %v", err)
	}
}

func TestDirectUnknownSchemaStaysOnDisk(t *testing.T) {
	p := testSpool(t, t.TempDir())
	p.cfg.SpoolMaxBytes = 1 << 20
	p.mode = "doris"
	p.direct = &directWriter{limits: config.BatchLimits{Rows: 1, Bytes: 32768, FlushMS: 1}}
	enqueueTest(t, p, &kgo.Record{Key: []byte("key"), Value: []byte(`{"schema_version":999}`)})
	batch, err := p.nextDirect(context.Background(), time.Now())
	if batch != nil || err == nil || !strings.Contains(err.Error(), "unknown_schema") || p.byTarget["doris"].count != 1 {
		t.Fatalf("unknown schema batch %v, error %v, pending %v", batch, err, p.byTarget)
	}
}
