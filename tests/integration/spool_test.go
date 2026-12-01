//go:build integration

package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/producer"
)

func TestSpoolAcknowledgedCrashReplay(t *testing.T) {
	dir, id := os.Getenv("TEST_SPOOL_CRASH_DIR"), os.Getenv("TEST_SPOOL_OBSERVATION_ID")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		id = uuid(t)
	}
	cfg := config.Kafka{SpoolDir: dir, Brokers: []string{"llm-token-stats-kafka:9092"}, Topic: "llm-metering-development"}
	h := &health.State{}
	start := func() *producer.Producer {
		p, err := producer.New(context.Background(), cfg, h, func() { t.Error("producer shutdown timed out") })
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	waitMetric := func(name string) {
		eventually(t, func() bool {
			r := httptest.NewRecorder()
			h.Handler().ServeHTTP(r, httptest.NewRequest("GET", "/metrics", nil))
			return strings.Contains(r.Body.String(), "metering_"+name+"_total 1\n")
		})
	}
	local, err := sql.Open("sqlite", filepath.Join(dir, "pending.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	if child {
		p := start()
		defer p.Close()
		// Prevent the ACK from being committed locally without changing production code.
		if _, err := local.Exec("CREATE TRIGGER hold_ack BEFORE DELETE ON pending BEGIN SELECT RAISE(ABORT,'test confirmation window'); END"); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile("../../testdata/collection/usage-known.json")
		if err != nil {
			t.Fatal(err)
		}
		var event events.Event
		if err = json.Unmarshal(raw, &event); err != nil {
			t.Fatal(err)
		}
		event.ObservationID = id
		event.EventID = id + ":usage"
		now := time.Now().UnixMilli()
		event.RequestStartedAtMs = now - 1201
		event.RequestFinishedAtMs = events.Ptr(now - 6)
		event.ObservationEndedAtMs = events.Ptr(now - 1)
		event.EventCreatedAtMs = now
		p.Emit(&event)
		waitMetric("producer_success")
		proc, err := os.FindProcess(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal(proc.Kill())
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSpoolAcknowledgedCrashReplay$")
	cmd.Env = append(os.Environ(), "TEST_SPOOL_CRASH_DIR="+dir, "TEST_SPOOL_OBSERVATION_ID="+id)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != -1 {
		t.Fatalf("unexpected child exit: %v %s", err, out)
	}
	db := database(t)
	var part int
	var first int64
	eventually(t, func() bool {
		return db.QueryRow("SELECT kafka_partition,kafka_offset FROM metering_development.events_raw WHERE observation_id=?", id).Scan(&part, &first) == nil
	})
	if _, err = local.Exec("DROP TRIGGER hold_ack"); err != nil {
		t.Fatal(err)
	}
	p := start()
	defer p.Close()
	waitMetric("spool_reclaimed")
	eventually(t, func() bool {
		var end sql.NullInt64
		return db.QueryRow("SELECT MAX(next_offset) FROM metering_development.consumer_batch_receipts WHERE kafka_topic=? AND kafka_partition=?", cfg.Topic, part).Scan(&end) == nil && end.Valid && end.Int64 >= first+2
	})
	for _, table := range []string{"events_raw", "usage_effective"} {
		var rows, in, out int
		if err = db.QueryRow("SELECT COUNT(*),SUM(input_tokens),SUM(output_tokens) FROM metering_development."+table+" WHERE observation_id=?", id).Scan(&rows, &in, &out); err != nil || rows != 1 || in != 1000 || out != 500 {
			t.Fatalf("%s rows=%d tokens=%d/%d err=%v", table, rows, in, out, err)
		}
	}
}
