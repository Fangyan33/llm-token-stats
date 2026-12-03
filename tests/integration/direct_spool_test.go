//go:build integration

package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/doris"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/producer"
	"github.com/Fangyan33/llm-token-stats/internal/summaryworker"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
)

type loadFilter func(*http.Request) (*http.Response, error)

func (f loadFilter) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func spoolEvent(t *testing.T, id string) *events.Event {
	t.Helper()
	raw, err := os.ReadFile("../../testdata/collection/usage-known.json")
	if err != nil {
		t.Fatal(err)
	}
	var e events.Event
	if err := json.Unmarshal(raw, &e); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixMilli()
	e.ObservationID, e.EventID = id, id+":usage"
	e.RequestStartedAtMs = now - 1201
	e.RequestFinishedAtMs = events.Ptr(now - 6)
	e.ObservationEndedAtMs = events.Ptr(now - 1)
	e.EventCreatedAtMs = now
	return &e
}

func directConfig(dir, mode string) config.Config {
	return config.Config{
		Kafka:    config.Kafka{SpoolDir: dir, Brokers: []string{"llm-token-stats-kafka:9092"}, Topic: "llm-metering-development"},
		Observer: config.Observer{OutputMode: mode, DorisBatch: config.BatchLimits{Rows: 10, Bytes: 4 << 20, FlushMS: 20}, AcceptedConfigs: []string{"collection-v1"}},
		Doris:    config.Doris{FE: "http://llm-token-stats-doris:8040", DSNEnv: "DORIS_DSN", Database: "metering_development"},
	}
}

func startDirectProducer(t *testing.T, c config.Config, s *doris.Store) *producer.Producer {
	t.Helper()
	p, err := producer.NewObserver(context.Background(), c, &health.State{}, func() { t.Error("producer shutdown timed out") }, s)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDirectSpoolCrashReplay(t *testing.T) {
	t.Setenv("DORIS_DSN", dsn)
	if window := os.Getenv("TEST_DIRECT_CRASH_WINDOW"); window != "" {
		dir, id := os.Getenv("TEST_DIRECT_CRASH_DIR"), os.Getenv("TEST_DIRECT_CRASH_ID")
		cfg := directConfig(dir, "doris")
		store, err := doris.New(cfg.Doris)
		if err != nil {
			t.Fatal(err)
		}
		if window == "before_notifications" {
			store.HTTP.Transport = loadFilter(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == "/api/metering_development/summary_dirty_notifications/_stream_load" {
					return nil, errors.New("test holds summary notification upload")
				}
				return http.DefaultTransport.RoundTrip(r)
			})
		}
		p := startDirectProducer(t, cfg, store)
		local, err := sql.Open("sqlite", filepath.Join(dir, "pending.sqlite")+"?_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = local.Exec("CREATE TRIGGER hold_ack BEFORE DELETE ON pending BEGIN SELECT RAISE(ABORT,'test confirmation window'); END"); err != nil {
			t.Fatal(err)
		}
		p.Emit(spoolEvent(t, id))
		eventually(t, func() bool {
			var n int
			if window == "before_notifications" {
				err = store.DB.QueryRow("SELECT COUNT(*) FROM events_raw WHERE observation_id=?", id).Scan(&n)
			} else {
				err = store.DB.QueryRow("SELECT COUNT(*) FROM observer_batch_receipts r JOIN events_raw e ON r.observer_source_id=e.observer_source_id WHERE e.observation_id=?", id).Scan(&n)
			}
			return err == nil && n == 1
		})
		proc, err := os.FindProcess(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal(proc.Kill())
	}
	for _, window := range []string{"before_notifications", "after_receipt"} {
		t.Run(window, func(t *testing.T) {
			dir, id := t.TempDir(), uuid(t)
			cmd := exec.Command(os.Args[0], "-test.run=^TestDirectSpoolCrashReplay$")
			cmd.Env = append(os.Environ(), "TEST_DIRECT_CRASH_WINDOW="+window, "TEST_DIRECT_CRASH_DIR="+dir, "TEST_DIRECT_CRASH_ID="+id)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != -1 {
				t.Fatalf("child was not killed: %v %s", err, out)
			}
			local, err := sql.Open("sqlite", filepath.Join(dir, "pending.sqlite")+"?_pragma=busy_timeout(5000)")
			if err != nil {
				t.Fatal(err)
			}
			defer local.Close()
			if _, err = local.Exec("DROP TRIGGER hold_ack"); err != nil {
				t.Fatal(err)
			}
			cfg := directConfig(dir, "doris")
			store, err := doris.New(cfg.Doris)
			if err != nil {
				t.Fatal(err)
			}
			defer store.DB.Close()
			p := startDirectProducer(t, cfg, store)
			defer p.Close()
			eventually(t, func() bool {
				var n int
				return local.QueryRow("SELECT COUNT(*) FROM pending").Scan(&n) == nil && n == 0
			})
			for _, table := range []string{"events_raw", "usage_effective"} {
				var rows, in, out int
				if err := store.DB.QueryRow("SELECT COUNT(*),SUM(input_tokens),SUM(output_tokens) FROM "+table+" WHERE observation_id=?", id).Scan(&rows, &in, &out); err != nil || rows != 1 || in != 1000 || out != 500 {
					t.Fatalf("%s rows=%d tokens=%d/%d: %v", table, rows, in, out, err)
				}
			}
			var receipts, notifications int
			err = store.DB.QueryRow("SELECT COUNT(DISTINCT r.batch_id),COUNT(DISTINCT n.notification_id) FROM observer_batch_receipts r JOIN events_raw e ON r.observer_source_id=e.observer_source_id JOIN summary_dirty_notifications n ON r.batch_id=n.source_id WHERE e.observation_id=?", id).Scan(&receipts, &notifications)
			if err != nil || receipts != 1 || notifications != 1 {
				t.Fatalf("receipts=%d notifications=%d: %v", receipts, notifications, err)
			}
		})
	}
}

func TestObserverOutputModeSwitch(t *testing.T) {
	t.Setenv("DORIS_DSN", dsn)
	dir := t.TempDir()
	oldKafka, oldDoris, newKafka := uuid(t), uuid(t), uuid(t)
	blocked := directConfig(dir, "kafka")
	blocked.Kafka.Brokers = []string{"127.0.0.1:1"}
	p := startDirectProducer(t, blocked, nil)
	p.Emit(spoolEvent(t, oldKafka))
	p.Close()

	cfg := directConfig(dir, "doris")
	store, err := doris.New(cfg.Doris)
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB.Close()

	assertSource := func(id string, direct bool) {
		t.Helper()
		eventually(t, func() bool {
			var source, topic sql.NullString
			err := store.DB.QueryRow("SELECT observer_source_id,kafka_topic FROM events_raw WHERE observation_id=?", id).Scan(&source, &topic)
			return err == nil && source.Valid == direct && topic.Valid != direct
		})
	}
	newDoris := uuid(t)
	p = startDirectProducer(t, cfg, store)
	p.Emit(spoolEvent(t, newDoris))
	assertSource(oldKafka, false)
	assertSource(newDoris, true)
	p.Close()

	// Hold the Doris destination through the reverse switch, while Kafka stays healthy.
	outage := cfg.Doris
	outage.FE = "http://127.0.0.1:1"
	unavailable, err := doris.New(outage)
	if err != nil {
		t.Fatal(err)
	}
	defer unavailable.DB.Close()
	p = startDirectProducer(t, cfg, unavailable)
	p.Emit(spoolEvent(t, oldDoris))
	p.Close()

	cfg.Observer.OutputMode = "kafka"
	whileBlocked := uuid(t)
	p = startDirectProducer(t, cfg, unavailable)
	p.Emit(spoolEvent(t, whileBlocked))
	assertSource(whileBlocked, false)
	p.Close()

	p = startDirectProducer(t, cfg, store)
	defer p.Close()
	p.Emit(spoolEvent(t, newKafka))
	assertSource(oldDoris, true)
	assertSource(newKafka, false)
}

func TestDirectSpoolThroughput(t *testing.T) {
	t.Setenv("DORIS_DSN", dsn)
	cfg := directConfig(t.TempDir(), "doris")
	cfg.Observer.DorisBatch = config.BatchLimits{Rows: 10000, Bytes: 4 << 20, FlushMS: 60000}
	store, err := doris.New(cfg.Doris)
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB.Close()
	// Emit reported usage events at roughly twice the expected average aggregate event
	// rate of two events per call at 20 million calls per day.
	const rate, n = 960, 12000
	next := 0
	template := spoolEvent(t, uuid(t))
	makeRecord := func() *events.Event {
		next++
		copy := *template
		copy.ObservationID = fmt.Sprintf("541b532a-242a-45da-820f-%012x", next)
		copy.EventID = copy.ObservationID + ":usage"
		return &copy
	}
	feed := func(p *producer.Producer, count int, paced bool) {
		start := time.Now()
		for i := 0; i < count; i++ {
			if paced {
				time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second / rate)))
			}
			p.Emit(makeRecord())
		}
	}
	local, err := sql.Open("sqlite", filepath.Join(cfg.Kafka.SpoolDir, "pending.sqlite")+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	waitCount := func(expected int) {
		t.Helper()
		var count int
		deadline := time.Now().Add(10 * time.Minute)
		for time.Now().Before(deadline) {
			var source string
			if local.QueryRow("SELECT source_id FROM spool_source").Scan(&source) == nil {
				var pending int
				if store.DB.QueryRow("SELECT COUNT(*) FROM events_raw WHERE observer_source_id=?", source).Scan(&count) == nil &&
					count == expected && local.QueryRow("SELECT COUNT(*) FROM pending").Scan(&pending) == nil && pending == 0 {
					return
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatalf("expected %d Doris events and no backlog, observed %d Doris events", expected, count)
	}
	p := startDirectProducer(t, cfg, store)
	start := time.Now()
	feed(p, n, true)
	waitCount(n)
	steadyElapsed := time.Since(start)
	p.Close()

	pausedCfg := cfg
	pausedCfg.Doris.FE = "http://127.0.0.1:1"
	paused, err := doris.New(pausedCfg.Doris)
	if err != nil {
		t.Fatal(err)
	}
	defer paused.DB.Close()
	p = startDirectProducer(t, pausedCfg, paused)
	feed(p, n, false)
	p.Close()
	var count int
	var size int64
	if err := local.QueryRow("SELECT COUNT(*),SUM(size) FROM pending").Scan(&count, &size); err != nil || count != n {
		t.Fatalf("backlog count %d, bytes %d: %v", count, size, err)
	}
	var diskBytes int64
	for _, file := range []string{"pending.sqlite", "pending.sqlite-wal"} {
		if info, err := os.Stat(filepath.Join(cfg.Kafka.SpoolDir, file)); err == nil {
			diskBytes += info.Size()
		}
	}
	p = startDirectProducer(t, cfg, store)
	defer p.Close()
	start = time.Now()
	feed(p, n, true)
	waitCount(3 * n)
	recoveryElapsed := time.Since(start)
	t.Logf("steady events=%d duration=%s events/s=%.1f; recovery events=%d duration=%s events/s=%.1f; backlog bytes=%d SQLite bytes=%d",
		n, steadyElapsed, float64(n)/steadyElapsed.Seconds(), 2*n, recoveryElapsed, float64(2*n)/recoveryElapsed.Seconds(), size, diskBytes)
}

func TestDirectSpoolSummary(t *testing.T) {
	t.Setenv("DORIS_DSN", dsn)
	cfg := directConfig(t.TempDir(), "doris")
	store, err := doris.New(cfg.Doris)
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB.Close()
	date := statwindow.Day(time.Now()).AddDate(0, 0, -1)
	day, month := date.Format("2006-01-02"), statwindow.Month(date).Format("2006-01-02")
	// The fresh dynamic table has no historical partitions on first startup.
	if _, err = store.DB.Exec(`ALTER TABLE events_raw SET ("dynamic_partition.enable" = "false")`); err != nil {
		t.Fatal(err)
	}
	_, err = store.DB.Exec(fmt.Sprintf("ALTER TABLE events_raw ADD PARTITION IF NOT EXISTS p%s VALUES [('%s'),('%s'))", date.Format("20060102"), day, date.AddDate(0, 0, 1).Format("2006-01-02")))
	_, enableErr := store.DB.Exec(`ALTER TABLE events_raw SET ("dynamic_partition.enable" = "true")`)
	if err != nil || enableErr != nil {
		t.Fatalf("add historical partition: %v %v", err, enableErr)
	}
	e := spoolEvent(t, uuid(t))
	now := date.Add(time.Hour).UnixMilli()
	e.RequestStartedAtMs = now - 1201
	e.RequestFinishedAtMs = events.Ptr(now - 6)
	e.ObservationEndedAtMs = events.Ptr(now - 1)
	e.EventCreatedAtMs = now
	cluster := "direct-summary-" + e.ObservationID
	e.ClusterName = cluster
	p := startDirectProducer(t, cfg, store)
	defer p.Close()
	p.Emit(e)
	eventually(t, func() bool {
		var count int
		return store.DB.QueryRow("SELECT COUNT(*) FROM observer_batch_receipts r JOIN summary_dirty_notifications n ON n.source_id=r.batch_id JOIN events_raw e ON e.observer_source_id=r.observer_source_id WHERE e.observation_id=?", e.ObservationID).Scan(&count) == nil && count == 1
	})
	guard, err := summaryworker.LocalGuard(filepath.Join(t.TempDir(), "summary.lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	worker := summaryworker.Worker{Store: &summaryworker.Store{DB: store.DB, Database: cfg.Doris.Database}, Guard: guard,
		Config: summaryworker.Settings{CollectionStartDate: day, RefreshTimeoutSeconds: 60, PollIntervalSeconds: 1}}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	if err = worker.Run(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ table, dateField, date string }{{"usage_daily_mv", "request_date", day}, {"usage_monthly_mv", "request_month", month}} {
		var count, tokens int
		err = store.DB.QueryRow("SELECT SUM(usage_record_count),SUM(total_tokens) FROM "+c.table+" WHERE "+c.dateField+"=? AND cluster_name=?", c.date, cluster).Scan(&count, &tokens)
		if err != nil || count != 1 || tokens != 1500 {
			t.Fatalf("%s requests=%d tokens=%d: %v", c.table, count, tokens, err)
		}
	}
}
