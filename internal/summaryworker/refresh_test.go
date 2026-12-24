package summaryworker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/go-sql-driver/mysql"
)

func TestMatchTaskDoesNotConfuseOldOrOtherRefresh(t *testing.T) {
	raw, _ := json.Marshal(map[string]any{"triggerMode": "MANUAL", "isComplete": false, "partitions": []string{"p_20261027_20261028"}})
	r := Run{Partition: "p_20261027_20261028", Baseline: []string{"old"}}
	old := map[string]string{"TaskId": "old", "TaskContext": string(raw)}
	fresh := map[string]string{"TaskId": "new", "TaskContext": string(raw)}
	if row, e := matchTask(r, []map[string]string{old, fresh}); e != nil || row["TaskId"] != "new" {
		t.Fatal(row, e)
	}
	r.TaskID = "old"
	if row, e := matchTask(r, []map[string]string{old, fresh}); e != nil || row["TaskId"] != "old" {
		t.Fatal(row, e)
	}
	r.TaskID = ""
	other := map[string]string{"TaskId": "other", "TaskContext": `{"triggerMode":"MANUAL","partitions":["p_today"]}`}
	if _, e := matchTask(r, []map[string]string{fresh, other}); e == nil {
		t.Fatal("accepted competing partition refresh")
	}
	copy := map[string]string{"TaskId": "duplicate", "TaskContext": string(raw)}
	if _, e := matchTask(r, []map[string]string{fresh, copy}); e == nil {
		t.Fatal("accepted ambiguous task")
	}
	if _, e := taskContextPartitions(`{"triggerMode":"SYSTEM","isComplete":true}`); e == nil {
		t.Fatal("accepted automatic refresh")
	}
}
func TestLocalGuardExcludesConcurrentEntrypoints(t *testing.T) {
	p := filepath.Join(t.TempDir(), "lock")
	g, e := LocalGuard(p)
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	if other, e := LocalGuard(p); e == nil {
		other.Close()
		t.Fatal("concurrent worker accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if g.Check(ctx) == nil {
		t.Fatal("ignored cancellation")
	}
}
func TestSummarySettingsRequireExplicitCollectionAndLock(t *testing.T) {
	c := Config{}
	if c.Defaults() == nil {
		t.Fatal("accepted unspecified source coverage")
	}
	if _, e := ParseDate("2026-02-30"); e == nil {
		t.Fatal("accepted invalid date")
	}
	date, e := ParseDate("2026-12-01")
	if e != nil || date.UTC().Format(time.RFC3339) != "2026-11-30T16:00:00Z" {
		t.Fatalf("date was not parsed as Beijing midnight: %v %v", date, e)
	}
}

func TestLeaseGuardRejectsStaleOrLostOwnership(t *testing.T) {
	g := &kubeGuard{last: time.Now()}
	if e := g.Check(context.Background()); e != nil {
		t.Fatal(e)
	}
	g.last = time.Now().Add(-46 * time.Second)
	if g.Check(context.Background()) == nil {
		t.Fatal("stale renewal accepted")
	}
	g.last = time.Now()
	g.lost = true
	if g.Check(context.Background()) == nil {
		t.Fatal("lost lease accepted")
	}
}

func TestReadConfigAppliesTimeoutDefaults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	b := []byte(`{"doris":{"database":"metering_test","dsn_env":"TEST_DSN"},"summary_worker":{"collection_start_date":"2026-10-01","lock_mode":"local","lock_file":"/tmp/test-summary.lock"}}`)
	if e := os.WriteFile(path, b, 0600); e != nil {
		t.Fatal(e)
	}
	c, e := ReadConfig(path)
	if e != nil {
		t.Fatal(e)
	}
	if c.Worker.RefreshTimeoutSeconds != 1800 || c.Worker.PollIntervalSeconds != 2 || c.Worker.MaxRunSeconds != 21600 {
		t.Fatalf("defaults lost: %+v", c.Worker)
	}
}

func TestTakeoverWaitsForOldSQL(t *testing.T) {
	rows := []map[string]string{{"CurrentConnected": "Yes", "Command": "Query", "Db": "metering_test"}, {"CurrentConnected": "No", "Command": "Sleep", "Db": "metering_test"}}
	if e := sqlIdle(rows, "metering_test"); e != nil {
		t.Fatal(e)
	}
	rows[1]["Command"] = "Query"
	if sqlIdle(rows, "metering_test") == nil {
		t.Fatal("in-flight old SQL ignored")
	}
	if sqlIdle([]map[string]string{{"Db": "metering_test"}}, "metering_test") == nil {
		t.Fatal("unknown metadata accepted")
	}
}

func TestHourlyCoverage(t *testing.T) {
	r := Run{Date: "2026-12-31", CoverageStart: "2026-12-31 00:00:00"}
	for _, end := range []string{"2026-12-31 00:00:00", "2026-12-31 12:59:59", "2027-01-01 01:00:00", "invalid"} {
		r.CoverageEnd = end
		if validateHourWindow(r) == nil {
			t.Errorf("accepted %s", end)
		}
	}
	r.CoverageEnd = "2026-12-31 23:00:00"
	if err := validateHourWindow(r); err != nil {
		t.Fatal(err)
	}
	r.DailyVersions = map[string]string{r.Date: "version"}
	if validateHourWindow(r) == nil {
		t.Fatal("partial day cannot reconcile with a daily version")
	}
	r.CoverageEnd = "2027-01-01 00:00:00"
	if err := validateHourWindow(r); err != nil {
		t.Fatal(err)
	}
}

func TestRefreshRefusal(t *testing.T) {
	const partition = "p_20261224_20261225"
	for _, tc := range []struct{ message, want string }{
		{"CREATE command denied to user 'sensitive-account' for table 'sensitive-table'", "refresh_create_priv_denied"},
		{"partition not exist: " + partition, "refresh_partition_missing"},
		{"partition not exist: another", ""},
		{"unclassified failure", ""},
	} {
		err := &mysql.MySQLError{Number: 1105, Message: "errCode = 2, detailMessage = " + tc.message}
		got := refreshRefusal(err, partition)
		if got != tc.want {
			t.Errorf("got %q want %q", got, tc.want)
		}
		fields, _ := json.Marshal(logging.ErrorFields(logging.WithCause(got, err)))
		if strings.Contains(string(fields), "sensitive-") {
			t.Fatal("server details leaked")
		}
	}
	if refreshRefusal(errors.New("CREATE command denied to user unknown"), partition) != "" {
		t.Fatal("non-server error classified as refusal")
	}
}
