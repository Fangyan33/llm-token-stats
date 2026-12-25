//go:build integration

package summaryworker

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
	"github.com/twmb/franz-go/pkg/kgo"
)

func statements(s string) []string {
	var out []string
	var b strings.Builder
	quote := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			b.WriteByte(c)
			if c == '\\' && i+1 < len(s) {
				i++
				b.WriteByte(s[i])
			} else if c == quote {
				if i+1 < len(s) && s[i+1] == quote {
					i++
					b.WriteByte(s[i])
				} else {
					quote = 0
				}
			}
			continue
		}
		if c == '-' && i+1 < len(s) && s[i+1] == '-' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			b.WriteByte('\n')
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
		}
		if c == ';' {
			if v := strings.TrimSpace(b.String()); v != "" {
				out = append(out, v)
			}
			b.Reset()
		} else {
			b.WriteByte(c)
		}
	}
	if v := strings.TrimSpace(b.String()); v != "" {
		out = append(out, v)
	}
	return out
}
func TestDorisNestedSummaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	name := "metering_mv_test_" + strings.ReplaceAll(newID(), "-", "")
	env := "METERING_MV_TEST_DSN"
	t.Setenv(env, "root@tcp(127.0.0.1:19030)/"+name+"?timeout=5s&interpolateParams=true")
	admin, e := sql.Open("mysql", "root@tcp(127.0.0.1:19030)/?timeout=5s&readTimeout=30s&interpolateParams=true")
	if e != nil {
		t.Fatal(e)
	}
	defer admin.Close()
	if _, e = admin.ExecContext(ctx, "CREATE DATABASE "+name+` PROPERTIES ("replication_allocation"="tag.location.default:1")`); e != nil {
		t.Fatal(e)
	}
	defer admin.ExecContext(context.Background(), "DROP DATABASE "+name)
	for pass := 0; pass < 2; pass++ {
		for _, f := range []string{"001_init.sql", "002_consumer_coordination.sql", "003_usage_summaries.sql"} {
			b, e := os.ReadFile(filepath.Join("../../migrations/doris/metering", f))
			if e != nil {
				t.Fatal(e)
			}
			for _, q := range statements(strings.ReplaceAll(string(b), "metering", name)) {
				if _, e = admin.ExecContext(ctx, q); e != nil {
					t.Fatalf("pass %d %s: %s: %v", pass+1, f, q[:min(160, len(q))], e)
				}
			}
		}
	}
	store, e := Open(config.Doris{Database: name, DSNEnv: env})
	if e != nil {
		t.Fatal(e)
	}
	defer store.DB.Close()
	for _, relation := range []struct{ name, kind string }{
		{"events_raw", "TABLE"}, {"request_conflict_ids", "TABLE"}, {"ingest_rejections", "TABLE"},
		{"summary_dirty_notifications", "TABLE"}, {"consumer_batch_receipts", "TABLE"},
		{"consumer_partition_origins", "TABLE"}, {"consumer_partition_gaps", "TABLE"},
		{"summary_mv_refresh_runs", "TABLE"}, {"summary_mv_refresh_inputs", "TABLE"}, {"summary_mv_refresh_state", "TABLE"},
		{"request_hourly_mv", "MATERIALIZED VIEW"}, {"usage_hourly_mv", "MATERIALIZED VIEW"}, {"usage_daily_mv", "MATERIALIZED VIEW"}, {"usage_monthly_mv", "MATERIALIZED VIEW"},
	} {
		rows, err := store.rows(ctx, "SHOW CREATE "+relation.kind+" "+store.table(relation.name))
		if err != nil || len(rows) != 1 {
			t.Fatalf("%s definition: %v", relation.name, err)
		}
		var ddl string
		for key, value := range rows[0] {
			if strings.Contains(strings.ToLower(key), "create") {
				ddl = strings.Join(strings.Fields(value), "")
			}
		}
		if !strings.Contains(ddl, `"replication_allocation"="tag.location.default:1"`) {
			t.Fatalf("%s did not inherit the database replica allocation", relation.name)
		}
	}
	for table, buckets := range map[string]string{"events_raw": "16", "ingest_rejections": "8"} {
		partitions, err := store.rows(ctx, "SHOW PARTITIONS FROM "+store.table(table))
		if err != nil || len(partitions) == 0 {
			t.Fatalf("%s dynamic partitions: %v", table, err)
		}
		for _, partition := range partitions {
			if partition["Buckets"] != buckets || partition["ReplicationNum"] != "1" {
				t.Fatalf("%s.%s buckets/replicas = %s/%s, want %s/1", table, partition["PartitionName"], partition["Buckets"], partition["ReplicationNum"], buckets)
			}
		}
	}
	t.Log("DDL executed twice; 14 objects inherited one replica; dynamic partitions retained 16/8 buckets")
	today := statwindow.Day(time.Now())
	yesterday := today.AddDate(0, 0, -1)
	if _, e = store.DB.ExecContext(ctx, "ALTER TABLE "+store.table("events_raw")+" SET (\"dynamic_partition.enable\"=\"false\")"); e != nil {
		t.Fatal(e)
	}
	for _, d := range []time.Time{yesterday, today} {
		q := "ALTER TABLE " + store.table("events_raw") + " ADD PARTITION IF NOT EXISTS p" + d.Format("20060102") + " VALUES [('" + d.Format("2006-01-02") + "'),('" + d.AddDate(0, 0, 1).Format("2006-01-02") + "'))"
		if _, e = store.DB.ExecContext(ctx, q); e != nil {
			t.Fatal(e)
		}
	}
	guard, e := LocalGuard(filepath.Join(t.TempDir(), "lock"))
	if e != nil {
		t.Fatal(e)
	}
	defer guard.Close()
	worker := Worker{Store: store, Config: Settings{CollectionStartDate: yesterday.Format("2006-01-02"), RefreshTimeoutSeconds: 60, PollIntervalSeconds: 1}, Guard: guard}
	insert := func(fixture string, date time.Time, unknown bool, customize ...func(*events.Event)) string {
		t.Helper()
		b, e := os.ReadFile("../../testdata/collection/" + fixture + ".json")
		if e != nil {
			t.Fatal(e)
		}
		var event events.Event
		if e = json.Unmarshal(b, &event); e != nil {
			t.Fatal(e)
		}
		id := newID()
		event.ObservationID = id
		event.EventID = id + ":usage"
		if fixture == "request-started" {
			event.EventID = id + ":start"
		}
		delta := date.Add(time.Minute).UnixMilli() - event.RequestStartedAtMs
		event.RequestStartedAtMs += delta
		for _, p := range []*int64{event.RequestFinishedAtMs, event.ObservationEndedAtMs} {
			if p != nil {
				*p += delta
			}
		}
		event.EventCreatedAtMs += delta
		if unknown {
			event.ApiKeyID = nil
			event.CustomerID = nil
			event.CustomerName = nil
			event.CustomerMappingVersion = nil
			event.CustomerMappingStatus = "lookup_not_implemented"
			event.IdentityStatus = "invalid"
			event.UsageEligible = false
			event.AnomalyCodes = events.Add(event.AnomalyCodes, "identity_invalid")
		}
		for _, change := range customize {
			change(&event)
		}
		id = event.ObservationID
		raw, _ := events.Canonical(&event)
		batch, e := consumer.Freeze([]*kgo.Record{{Topic: "synthetic-mv-test", Partition: 0, Offset: 1, Key: []byte(id), Value: raw, Timestamp: time.Now()}}, config.Consumer{Bytes: 4 << 20, AcceptedConfigs: []string{event.ConfigVersion}}, time.Now())
		if e != nil {
			t.Fatal(e)
		}
		if len(batch.Raw) != 1 {
			t.Fatalf("fixture rejected: %+v", batch.Rejected)
		}
		row := batch.Raw[0]
		keys := make([]string, 0, len(row))
		for k := range row {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		args := []any{}
		marks := []string{}
		for _, k := range keys {
			args = append(args, row[k])
			marks = append(marks, "?")
		}
		// Array values must be represented as SQL array literals, while all scalars use parameters.
		for i, k := range keys {
			if k == "anomaly_codes" {
				arr := row[k].([]any)
				parts := []string{}
				for _, v := range arr {
					parts = append(parts, "'"+v.(string)+"'")
				}
				marks[i] = "[" + strings.Join(parts, ",") + "]"
			}
		}
		args = nil
		for i, k := range keys {
			if k == "request_headers" {
				b, _ := json.Marshal(row[k])
				marks[i] = "CAST(? AS MAP<STRING, STRING>)"
				args = append(args, string(b))
			} else if marks[i] == "?" {
				args = append(args, row[k])
			}
		}
		if _, e = store.DB.ExecContext(ctx, "INSERT INTO "+store.table("events_raw")+" (`"+strings.Join(keys, "`,`")+"`) VALUES ("+strings.Join(marks, ",")+")", args...); e != nil {
			t.Fatal(e)
		}
		return id
	}
	id := insert("usage-known", yesterday, true)
	insert("usage-zero", yesterday, false, func(event *events.Event) {
		event.ObservationStatus = events.Ptr("partial")
		event.BusinessOutcome = events.Ptr("stream_incomplete")
		event.TerminalObserved = false
		event.RequestFinishedAtMs = nil
		event.UsageEligible = false
		event.AnomalyCodes = events.Add(event.AnomalyCodes, "missing_end")
	})
	insert("usage-zero", yesterday, false, func(event *events.Event) {
		event.ServiceName = events.Ptr("更名服务")
		event.CustomerName = events.Ptr("更名客户")
		event.ProviderName = events.Ptr("更名供应商")
	})
	insert("usage-unknown", yesterday, true, func(event *events.Event) {
		event.ServiceID = nil
		event.ServiceName = nil
		event.ProviderID = nil
		event.ProviderName = nil
		event.MappingVersion = nil
		event.MappingStatus = "lookup_not_implemented"
	})
	for _, status := range []int64{429, 503, 503} {
		insert("usage-unknown", today, false, func(event *events.Event) {
			event.HTTPStatus = events.Ptr(status)
			event.UserID = events.Ptr("test-user")
		})
	}
	paired := insert("usage-known", today, false)
	insert("request-started", today, false, func(event *events.Event) {
		event.ObservationID = paired
		event.EventID = paired + ":start"
	})
	boundaryHour := today.Add(2 * time.Hour)
	insert("usage-known", boundaryHour.Add(-time.Minute-time.Millisecond), false)
	insert("usage-known", boundaryHour.Add(-time.Minute), false)
	insert("request-started", boundaryHour, false)
	worker.Now = func() time.Time { return boundaryHour.UTC() }
	worker.Scheduled = true // missed 01:00, must catch up

	for _, view := range []string{"event_details", "requests", "usage_effective", "request_statistics"} {
		var count int
		if e = store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+store.table(view)+" WHERE observation_id=?", id).Scan(&count); e != nil || count != 1 {
			t.Fatalf("%s lost the valid request: count=%d err=%v", view, count, e)
		}
	}
	// Create an expired empty date and the earliest retained date; cleanup must keep the whole month.
	if _, e = store.DB.ExecContext(ctx, "ALTER TABLE "+store.table("events_raw")+" SET (\"dynamic_partition.enable\"=\"false\")"); e != nil {
		t.Fatal(e)
	}
	cutoff := statwindow.Start(today)
	for _, d := range []time.Time{cutoff.AddDate(0, 0, -1), cutoff} {
		q := "ALTER TABLE " + store.table("events_raw") + " ADD PARTITION IF NOT EXISTS p" + d.Format("20060102") + " VALUES [('" + d.Format("2006-01-02") + "'),('" + d.AddDate(0, 0, 1).Format("2006-01-02") + "'))"
		if _, e = store.DB.ExecContext(ctx, q); e != nil {
			t.Fatal(e)
		}
	}

	// Both real-time views use Beijing today, even before the first successful refresh.
	checkTotals := func(view string, date time.Time, want int) {
		t.Helper()
		metric := "request_count"
		if strings.HasPrefix(view, "usage_") {
			metric = "usage_record_count"
		}
		var got int
		query := "SELECT COALESCE(SUM(" + metric + "),0) FROM " + store.table(view) + " WHERE request_date=?"
		if err := store.DB.QueryRowContext(ctx, query, statwindow.Date(date)).Scan(&got); err != nil || got != want {
			t.Fatalf("%s %s got %d want %d err=%v", view, statwindow.Date(date), got, want, err)
		}
	}
	checkRealtime := func(usage, requests int) {
		t.Helper()
		checkTotals("usage_hourly_realtime", today, usage)
		checkTotals("request_hourly_realtime", today, requests)
	}
	checkCombined := func(usage, requests int) {
		t.Helper()
		checkTotals("usage_hourly_all", today, usage)
		checkTotals("request_hourly_all", today, requests)
	}
	checkRealtime(3, 7)
	checkCombined(3, 7)
	checkTotals("usage_hourly_realtime", yesterday, 0)
	checkTotals("request_hourly_realtime", yesterday, 0)

	// Snapshot the immutable old qualification and hash before backfill.
	var original string
	if e = store.DB.QueryRowContext(ctx, "SELECT event_json FROM "+store.table("events_raw")+" WHERE observation_id=?", id).Scan(&original); e != nil {
		t.Fatal(e)
	}
	if e = worker.Run(ctx, "", ""); e != nil {
		t.Fatal(e)
	}
	checkHour := func(hour time.Time, want int) {
		t.Helper()
		var got int
		if err := store.DB.QueryRowContext(ctx, "SELECT COALESCE(SUM(usage_record_count),0) FROM "+store.table("usage_hourly")+" WHERE request_hour=?", hour.Format(hourLayout)).Scan(&got); err != nil || got != want {
			t.Fatalf("hour %v: got %d want %d err=%v", hour, got, want, err)
		}
	}
	checkHour(today, 1)
	checkHour(today.Add(time.Hour), 1)
	checkHour(boundaryHour, 0)
	checkHour(yesterday, 3)
	checkRequests := func(hour time.Time, want int) {
		t.Helper()
		var got int
		if err := store.DB.QueryRowContext(ctx, "SELECT COALESCE(SUM(request_count),0) FROM "+store.table("request_hourly")+" WHERE request_hour=?", hour.Format(hourLayout)).Scan(&got); err != nil || got != want {
			t.Fatalf("request hour %v: got %d want %d err=%v", hour, got, want, err)
		}
	}
	checkRequests(today, 4)
	checkRequests(boundaryHour, 0)
	checkRequests(yesterday, 4)
	checkRealtime(1, 2)
	checkCombined(3, 7)
	checkTotals("usage_hourly_all", yesterday, 3)
	checkTotals("request_hourly_all", yesterday, 4)
	var realtimeTokens int64
	if err := store.DB.QueryRowContext(ctx, "SELECT SUM(total_tokens) FROM "+store.table("usage_hourly_realtime")+" WHERE request_hour=?", boundaryHour.Format(hourLayout)).Scan(&realtimeTokens); err != nil || realtimeTokens != 1500 {
		t.Fatal("boundary tokens", realtimeTokens, err)
	}
	for code, want := range map[int]int{429: 1, 503: 2} {
		var got int
		err := store.DB.QueryRowContext(ctx, "SELECT SUM(request_count) FROM "+store.table("request_hourly")+" WHERE request_hour=? AND http_status=? AND user_id='test-user' AND api_key_id IS NOT NULL AND customer_id IS NOT NULL AND provider_id IS NOT NULL", today.Format(hourLayout), code).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("status %d: got %d want %d err=%v", code, got, want, err)
		}
	}
	initialDay, err := store.state(ctx, "DAY", statwindow.Date(yesterday))
	if err != nil || initialDay.SuccessID == "" {
		t.Fatal("daily catchup", initialDay, err)
	}
	insert("usage-known", today, false) // late event
	// Published hours stay unchanged until the next partition refresh.
	checkRealtime(1, 2)
	checkCombined(3, 7)
	worker.Now = func() time.Time { return boundaryHour.Add(time.Hour) }
	if e = worker.Run(ctx, "", ""); e != nil {
		t.Fatal(e)
	}
	checkHour(today, 2)
	checkRequests(today, 5)
	checkRequests(boundaryHour, 2)
	checkRealtime(0, 0)
	checkCombined(4, 8)
	checkHour(boundaryHour, 1)
	afterDay, err := store.state(ctx, "DAY", statwindow.Date(yesterday))
	if err != nil || afterDay.SuccessID != initialDay.SuccessID {
		t.Fatal("unexpected daily rerun", afterDay, err)
	}
	// Recover today's completed task without advancing its coverage or consuming DAY notifications.
	var encoded string
	for _, kind := range hourlyKinds {
		if err = store.DB.QueryRowContext(ctx, "SELECT record_json FROM "+store.table("summary_mv_refresh_runs")+" WHERE period_type=? AND period_start=? AND status='SUCCEEDED' ORDER BY updated_at DESC LIMIT 1", kind, statwindow.Date(today)).Scan(&encoded); err != nil {
			t.Fatal(err)
		}
		var interrupted Run
		if err = json.Unmarshal([]byte(encoded), &interrupted); err != nil {
			t.Fatal(err)
		}
		interrupted.Status = "UNCERTAIN"
		if err = store.saveRun(ctx, interrupted); err != nil {
			t.Fatal(err)
		}
		if err = store.saveState(ctx, State{Kind: kind, Date: interrupted.Date, Status: "RUNNING", ActiveID: interrupted.ID}); err != nil {
			t.Fatal(err)
		}
		if kind == requestHour {
			checkRequests(today, 0)
			checkRealtime(0, 8)
			checkHour(today, 2)
		} else {
			checkHour(today, 0)
			checkRealtime(4, 0)
			checkRequests(today, 5)
		}
		checkCombined(4, 8)
		if err = worker.recover(ctx, today, cutoff); err != nil {
			t.Fatal(err)
		}
		checkHour(today, 2)
		checkHour(boundaryHour, 1)
		checkRequests(today, 5)
	}
	worker.Scheduled = false
	var requests int
	var tokens sql.NullInt64
	if e = store.DB.QueryRowContext(ctx, "SELECT SUM(usage_record_count),SUM(total_tokens) FROM "+store.table("usage_daily_mv")+" WHERE request_date=?", yesterday.Format("2006-01-02")).Scan(&requests, &tokens); e != nil {
		t.Fatal(e)
	}
	if requests != 3 || !tokens.Valid || tokens.Int64 != 1500 {
		t.Fatalf("totals requests=%d tokens=%+v", requests, tokens)
	}
	for _, query := range []struct{ table, column string }{
		{"events_raw", "request_date"}, {"requests", "request_date"}, {"usage_daily_mv", "request_date"},
	} {
		rows, err := store.DB.QueryContext(ctx, "EXPLAIN SELECT * FROM "+store.table(query.table)+" WHERE "+query.column+"=?", yesterday.Format("2006-01-02"))
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
			if strings.Contains(line, "partitions=") {
				t.Logf("%s: %s", query.table, strings.TrimSpace(line))
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		if query.table != "requests" && !strings.Contains(plan.String(), "partitions=1/") {
			t.Fatalf("%s did not prune to a single Beijing date partition: %s", query.table, plan.String())
		}
		if err := os.MkdirAll("../../dist", 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile("../../dist/beijing-explain-"+query.table+".txt", []byte(plan.String()), 0644); err != nil {
			t.Fatal(err)
		}
	}
	// Name changes split a stable ID group at both aggregation levels.
	// Unknown customers retain known service/provider names; all-unknown names stay NULL.
	for _, period := range []struct{ view, column, date string }{
		{"usage_daily_mv", "request_date", yesterday.Format("2006-01-02")},
		{"usage_monthly_mv", "request_month", statwindow.Month(yesterday).Format("2006-01-02")},
	} {
		for _, test := range []struct {
			predicate string
			names     [3]sql.NullString
			requests  int
		}{
			{"customer_id IS NOT NULL AND service_name='更名服务' AND usage_source='reported'", [3]sql.NullString{{String: "更名服务", Valid: true}, {String: "更名客户", Valid: true}, {String: "更名供应商", Valid: true}}, 1},
			{"customer_id IS NOT NULL AND service_name='模型服务 A' AND usage_source='reported'", [3]sql.NullString{{String: "模型服务 A", Valid: true}, {String: "客户 A", Valid: true}, {String: "供应商 A", Valid: true}}, 1},
			{"customer_id IS NULL AND usage_source='reported'", [3]sql.NullString{{String: "模型服务 A", Valid: true}, {}, {String: "供应商 A", Valid: true}}, 1},
		} {
			var names [3]sql.NullString
			var count int
			query := "SELECT service_name,customer_name,provider_name,usage_record_count FROM " + store.table(period.view) + " WHERE " + period.column + "=? AND " + test.predicate
			if e = store.DB.QueryRowContext(ctx, query, period.date).Scan(&names[0], &names[1], &names[2], &count); e != nil {
				t.Fatal(e)
			}
			if names != test.names || count != test.requests {
				t.Fatalf("%s %s: names=%+v requests=%d, want names=%+v requests=%d", period.view, test.predicate, names, count, test.names, test.requests)
			}
		}
	}
	var count int
	store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+store.table("usage_daily_mv")+" WHERE request_date>=?", today.Format("2006-01-02")).Scan(&count)
	if count != 0 {
		t.Fatal("today was computed")
	}
	var after string
	store.DB.QueryRowContext(ctx, "SELECT event_json FROM "+store.table("events_raw")+" WHERE observation_id=?", id).Scan(&after)
	if after != original {
		t.Fatal("historical event mutated")
	}
	ps, e := store.partitions(ctx, "events_raw")
	if e != nil {
		t.Fatal(e)
	}
	if _, ok := ps[cutoff.Format("2006-01-02")]; !ok {
		t.Fatal("earliest retained month was truncated")
	}
	if _, ok := ps[cutoff.AddDate(0, 0, -1).Format("2006-01-02")]; ok {
		t.Fatal("expired date retained")
	}
	var zero sql.NullInt64
	if e = store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+store.table("usage_daily_mv")+" WHERE request_date=? AND usage_source='unknown'", yesterday.Format("2006-01-02")).Scan(&count); e != nil || count != 0 {
		t.Fatal("unexpected unknown usage group", count, e)
	}
	if e = store.DB.QueryRowContext(ctx, "SELECT SUM(total_tokens) FROM "+store.table("usage_daily_mv")+" WHERE request_date=? AND customer_id IS NOT NULL AND api_key_id IS NOT NULL", yesterday.Format("2006-01-02")).Scan(&zero); e != nil {
		t.Fatal(e)
	}
	if !zero.Valid || zero.Int64 != 0 {
		t.Fatal("customer query included unknown attribution", zero)
	}
	// Simulate a process dying after a successful task but before state publication.
	tasks, e := store.tasks(ctx, "usage_daily_mv")
	if e != nil || len(tasks) == 0 {
		t.Fatal(e)
	}
	recovered := Run{Kind: "DAY", Date: yesterday.Format("2006-01-02"), ID: newID(), Status: "UNCERTAIN", View: "usage_daily_mv", Partition: partitionName(yesterday, today), TaskID: tasks[0]["TaskId"], Submitted: true, InputDigest: events.Tuple([]string{}), CoverageStart: yesterday.Format("2006-01-02"), CoverageEnd: today.Format("2006-01-02")}
	if e = store.saveRun(ctx, recovered); e != nil {
		t.Fatal(e)
	}
	if e = worker.recover(ctx, today, cutoff); e != nil {
		t.Fatal(e)
	}
	var status string
	if e = store.DB.QueryRowContext(ctx, "SELECT status FROM "+store.table("summary_mv_refresh_runs")+" WHERE refresh_id=?", recovered.ID).Scan(&status); e != nil || status != "SUCCEEDED" {
		t.Fatal("lost acknowledgement not recovered", status, e)
	}

	// Incomplete input capture is discarded before submission; it never acknowledges notifications.
	incomplete := Run{Kind: "DAY", Date: yesterday.Format("2006-01-02"), ID: newID(), Status: "PENDING", View: "usage_daily_mv", Partition: partitionName(yesterday, today), InputCount: 1, InputDigest: events.Tuple([]string{"missing"}), CoverageStart: yesterday.Format("2006-01-02"), CoverageEnd: today.Format("2006-01-02")}
	if e = store.saveRun(ctx, incomplete); e != nil {
		t.Fatal(e)
	}
	if e = worker.recover(ctx, today, cutoff); e != nil {
		t.Fatal(e)
	}
	if e = store.DB.QueryRowContext(ctx, "SELECT status FROM "+store.table("summary_mv_refresh_runs")+" WHERE refresh_id=?", incomplete.ID).Scan(&status); e != nil || status != "FAILED" {
		t.Fatal("partial inputs were accepted", status, e)
	}
	// A missing task record leaves inputs pending, then safely recomputes on the next run.
	missingTask := recovered
	missingTask.ID = newID()
	missingTask.Status = "UNCERTAIN"
	missingTask.TaskID = "missing-task"
	missingTask.Submitted = true
	if e = store.saveRun(ctx, missingTask); e != nil {
		t.Fatal(e)
	}
	if e = worker.recover(ctx, today, cutoff); e == nil {
		t.Fatal("missing task acknowledged as success")
	}
	if e = worker.recover(ctx, today, cutoff); e != nil {
		t.Fatal(e)
	}
	if e = store.DB.QueryRowContext(ctx, "SELECT status FROM "+store.table("summary_mv_refresh_runs")+" WHERE refresh_id=?", missingTask.ID).Scan(&status); e != nil || status != "SUCCEEDED" {
		t.Fatal("missing task did not recover", status, e)
	}

	// A conflict-only notification must withdraw a previously counted historical request.
	_, e = store.DB.ExecContext(ctx, "INSERT INTO "+store.table("request_conflict_ids")+" VALUES (?,?)", id, stamp())
	if e != nil {
		t.Fatal(e)
	}
	if err := worker.validateRequestHours(ctx, Run{Date: statwindow.Date(yesterday), View: "request_hourly_mv"}); err == nil {
		t.Fatal("request validation accepted a stale group after conflict")
	}
	_, e = store.DB.ExecContext(ctx, "INSERT INTO "+store.table("summary_dirty_notifications")+" (stat_date,notification_id,reason,source_id,evidence_hash,created_at) VALUES (?,?,'CONFLICT','synthetic',?,?)", yesterday.Format("2006-01-02"), events.Hash([]byte(id)), events.Hash([]byte(id)), stamp())
	if e != nil {
		t.Fatal(e)
	}
	if e = worker.Run(ctx, "", ""); e != nil {
		t.Fatal(e)
	}
	if e = store.DB.QueryRowContext(ctx, "SELECT SUM(usage_record_count),SUM(total_tokens) FROM "+store.table("usage_daily_mv")+" WHERE request_date=?", yesterday.Format("2006-01-02")).Scan(&requests, &tokens); e != nil {
		t.Fatal(e)
	}
	if requests != 2 || !tokens.Valid || tokens.Int64 != 0 {
		t.Fatalf("conflict not withdrawn: %d %+v", requests, tokens)
	}
	checkRequests(yesterday, 3)
	ids, e := store.notifications(ctx, yesterday.Format("2006-01-02"))
	if e != nil || len(ids) != 0 {
		t.Fatalf("notification not acknowledged %v %v", ids, e)
	}
	// Withdraw every remaining request: a zero-row refresh must delete old groups.
	if _, e = store.DB.ExecContext(ctx, "INSERT INTO "+store.table("request_conflict_ids")+" SELECT observation_id, NOW(3) FROM "+store.table("events_raw")+" WHERE request_date=?", yesterday.Format("2006-01-02")); e != nil {
		t.Fatal(e)
	}
	if e = worker.Run(ctx, statwindow.Date(yesterday), statwindow.Date(today)); e != nil {
		t.Fatal(e)
	}
	if e = store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+store.table("usage_daily_mv")+" WHERE request_date=?", yesterday.Format("2006-01-02")).Scan(&count); e != nil || count != 0 {
		t.Fatal("zero replacement retained old groups", count, e)
	}
	checkHour(yesterday, 0)
	checkRequests(yesterday, 0)
	// A month-first run must write yesterday into the previous natural month.
	first := statwindow.Month(today).AddDate(0, -1, 0)
	last := first.AddDate(0, 0, -1)
	previous := last.AddDate(0, 0, -1)
	if _, e = store.DB.ExecContext(ctx, "ALTER TABLE "+store.table("events_raw")+" SET (\"dynamic_partition.enable\"=\"false\")"); e != nil {
		t.Fatal(e)
	}
	for _, date := range []time.Time{previous, last, first} {
		q := "ALTER TABLE " + store.table("events_raw") + " ADD PARTITION IF NOT EXISTS p" + date.Format("20060102") + " VALUES [('" + date.Format("2006-01-02") + "'),('" + date.AddDate(0, 0, 1).Format("2006-01-02") + "'))"
		if _, e = store.DB.ExecContext(ctx, q); e != nil {
			t.Fatal(e)
		}
	}
	// Adjacent milliseconds on the same UTC date fall into different Beijing days.
	beforeMidnight := insert("usage-known", last.Add(-time.Minute-time.Millisecond), true)
	atMidnight := insert("usage-known", last.Add(-time.Minute), true)
	for _, boundary := range []struct{ id, date string }{
		{beforeMidnight, previous.Format("2006-01-02")},
		{atMidnight, last.Format("2006-01-02")},
	} {
		var actual string
		if e = store.DB.QueryRowContext(ctx, "SELECT CAST(request_date AS STRING) FROM "+store.table("events_raw")+" WHERE observation_id=?", boundary.id).Scan(&actual); e != nil || actual != boundary.date {
			t.Fatalf("Beijing boundary date: got=%s want=%s err=%v", actual, boundary.date, e)
		}
	}
	worker.Config.CollectionStartDate = previous.Format("2006-01-02")
	worker.Scheduled = true
	worker.Now = func() time.Time { return first.UTC() }
	if e = worker.Run(ctx, "", ""); e != nil {
		t.Fatal(e)
	}
	checkHour(last, 1)
	worker.Now = func() time.Time { return first.Add(time.Hour).UTC() } // Beijing 01:00, still the previous UTC month.
	if e = worker.Run(ctx, "", ""); e != nil {
		t.Fatal(e)
	}
	checkHour(previous.Add(23*time.Hour), 1)
	checkHour(last, 1)
	state, e := store.state(ctx, "MONTH", statwindow.Month(last).Format("2006-01-02"))
	if e != nil || state.Status != "SUCCEEDED" || state.CoverageEnd != first.Format("2006-01-02") {
		t.Fatal("month boundary", state, e)
	}
	var serviceName, providerName string
	var customerName sql.NullString
	if e = store.DB.QueryRowContext(ctx, "SELECT service_name,customer_name,provider_name,usage_record_count,total_tokens FROM "+store.table("usage_monthly_mv")+" WHERE request_month=?", statwindow.Month(last).Format("2006-01-02")).Scan(&serviceName, &customerName, &providerName, &requests, &tokens); e != nil {
		t.Fatal(e)
	}
	if serviceName != "模型服务 A" || customerName.Valid || providerName != "供应商 A" || requests != 2 || !tokens.Valid || tokens.Int64 != 3000 {
		t.Fatalf("cross-day monthly names/totals: service=%q customer=%+v provider=%q requests=%d tokens=%+v", serviceName, customerName, providerName, requests, tokens)
	}
	// A second payload variant must disappear from the direct event_details projection.
	rows, e := store.DB.QueryContext(ctx, "SELECT * FROM "+store.table("events_raw")+" LIMIT 0")
	if e != nil {
		t.Fatal(e)
	}
	columns, e := rows.Columns()
	rows.Close()
	if e != nil {
		t.Fatal(e)
	}
	projection := make([]string, len(columns))
	for i, column := range columns {
		projection[i] = "`" + column + "`"
		if column == "payload_hash" {
			projection[i] = "'" + events.Hash([]byte("synthetic-variant")) + "'"
		}
	}
	if _, e = store.DB.ExecContext(ctx, "INSERT INTO "+store.table("events_raw")+" SELECT "+strings.Join(projection, ",")+" FROM "+store.table("events_raw")+" WHERE observation_id=?", id); e != nil {
		t.Fatal(e)
	}
	for _, test := range []struct {
		view  string
		count int
	}{{"event_conflicts", 1}, {"event_details", 0}, {"usage_effective", 0}} {
		var count int
		if e = store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+store.table(test.view)+" WHERE observation_id=?", id).Scan(&count); e != nil || count != test.count {
			t.Fatalf("%s conflict filtering: count=%d err=%v", test.view, count, e)
		}
	}

	// A valid interrupted month, including a partial first month, must still recover.
	var monthRun Run
	if err = store.DB.QueryRowContext(ctx, "SELECT record_json FROM "+store.table("summary_mv_refresh_runs")+" WHERE refresh_id=?", state.SuccessID).Scan(&encoded); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal([]byte(encoded), &monthRun); err != nil {
		t.Fatal(err)
	}
	monthRun.Status = "UNCERTAIN"
	if err = store.saveRun(ctx, monthRun); err != nil {
		t.Fatal(err)
	}
	if err = worker.recover(ctx, first, statwindow.Start(first)); err != nil {
		t.Fatal(err)
	}
	checkRun := func(want, code string) {
		t.Helper()
		var got Run
		if err := store.DB.QueryRowContext(ctx, "SELECT record_json FROM "+store.table("summary_mv_refresh_runs")+" WHERE refresh_id=?", monthRun.ID).Scan(&encoded); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(encoded), &got); err != nil || got.Status != want || got.ErrorCode != code {
			t.Fatalf("month status=%s code=%s err=%v", got.Status, got.ErrorCode, err)
		}
	}
	checkRun("SUCCEEDED", "")

	// Reproduce an interrupted month surviving 009 while its MV and DAY versions disappear.
	if err = store.saveRun(ctx, monthRun); err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../migrations/doris/upgrades/009_usage_summary_names.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range statements(strings.ReplaceAll(string(migration), "metering", name)) {
		if _, err = admin.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	worker.Config.CollectionStartDate = statwindow.Date(first)
	if err = worker.Run(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	checkRun("FAILED", "stale_month_inputs")
	hour, err := store.state(ctx, "HOUR", statwindow.Date(first))
	if err != nil || hour.Status != "SUCCEEDED" {
		t.Fatal("hour blocked after 009", hour, err)
	}
	if tasks, err := store.tasks(ctx, "usage_monthly_mv"); err != nil || len(tasks) != 0 {
		t.Fatal("obsolete month resubmitted", len(tasks), err)
	}

	// Restore the original collection window and verify rebuilding from retained raw data.
	worker.Config.CollectionStartDate = statwindow.Date(previous)
	if err = worker.Run(ctx, statwindow.Date(previous), statwindow.Date(first)); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := store.state(ctx, "MONTH", state.Date)
	if err != nil || rebuilt.Status != "SUCCEEDED" || rebuilt.SuccessID == monthRun.ID {
		t.Fatal("month not rebuilt", rebuilt, err)
	}
	if err = store.saveRun(ctx, monthRun); err != nil {
		t.Fatal(err)
	}
	if err = worker.recover(ctx, first, statwindow.Start(first)); err != nil {
		t.Fatal(err)
	}
	checkRun("FAILED", "stale_month_inputs")
	latest, err := store.state(ctx, "MONTH", state.Date)
	if err != nil || latest.SuccessID != rebuilt.SuccessID || latest.Status != "SUCCEEDED" {
		t.Fatal("new month overwritten", latest, err)
	}
}
