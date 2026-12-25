package summaryworker

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
)

func randomID() string {
	var b [16]byte
	if _, e := rand.Read(b[:]); e != nil {
		panic(e)
	}
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

// Run captures the Beijing cutoff once. from/to are optional, left-closed/right-open.
func (w *Worker) Run(ctx context.Context, from, to string) (result error) {
	started := time.Now()
	phase := "validate_range"
	defer func() {
		if result != nil {
			logging.Failure("summary_run_failed", "summary_run", result, "phase", phase, "duration_ms", time.Since(started).Milliseconds())
		}
	}()
	now := time.Now()
	if w.Now != nil {
		now = w.Now()
	}
	today := statwindow.Day(now)
	cutoff := statwindow.Start(now)
	start, e := ParseDate(w.Config.CollectionStartDate)
	if e != nil {
		return configdiag.Prefix(e, "summary_worker.collection_start_date")
	}
	if start.Before(cutoff) {
		start = cutoff
	}
	end := today
	if start.After(today) {
		return configdiag.New("collection_start_in_future", "summary_worker.collection_start_date", "date_in_future", "date no later than current Beijing day", nil)
	}
	if from != "" || to != "" {
		a, e := ParseDate(from)
		if e != nil {
			return configdiag.Prefix(e, "--backfill-from")
		}
		b, e := ParseDate(to)
		if e != nil {
			return configdiag.Prefix(e, "--backfill-to")
		}
		if !b.After(a) || a.Before(start) || b.After(today) {
			r := configdiag.New("invalid_backfill_range", "--backfill-from", "invalid_date_range", "collection start <= from < to <= current Beijing day", nil)
			r.Issues[0].RelatedField = "--backfill-to"
			return r
		}
		start = a
		end = b
	}
	if e = w.Guard.Check(ctx); e != nil {
		return e
	}
	logging.Info("summary_run_started", "from", start.Format("2006-01-02"), "to", end.Format("2006-01-02"), "time_zone", statwindow.Zone)
	phase = "check_definitions"
	if e = w.checkDefinitions(ctx); e != nil {
		return e
	}
	phase = "recover"
	if e = w.recover(ctx, today, cutoff); e != nil {
		return e
	}
	daily := !w.Scheduled || from != ""
	if !daily && !now.Before(today.Add(time.Hour)) {
		marker, err := w.Store.state(ctx, "SCHEDULE", statwindow.Date(today))
		if err != nil {
			return err
		}
		daily = marker.Status != "SUCCEEDED"
	}
	if daily {
		phase = "purge"
		if e = w.purge(ctx, cutoff); e != nil {
			return e
		}
	}
	phase = "refresh"
	parts, e := w.Store.partitions(ctx, "events_raw")
	if e != nil {
		return e
	}
	if from == "" {
		hour := now.In(statwindow.Location()).Truncate(time.Hour)
		if hour.After(today) {
			if e = w.hourly(ctx, parts, today, hour, "", true); e != nil {
				return e
			}
		} else if today.After(start) {
			if e = w.hourly(ctx, parts, today.AddDate(0, 0, -1), today, "", false); e != nil {
				return e
			}
		}
	}
	if !daily {
		logging.Info("summary_run_completed", "duration_ms", time.Since(started).Milliseconds())
		return nil
	}
	// Group work by month, yesterday's month first. Earlier months remain ordered.
	months := map[string][]time.Time{}
	for d := start; d.Before(end); d = d.AddDate(0, 0, 1) {
		key := statwindow.Month(d).Format("2006-01-02")
		months[key] = append(months[key], d)
	}
	keys := make([]string, 0, len(months))
	for m := range months {
		keys = append(keys, m)
	}
	sort.Strings(keys)
	recent := statwindow.Month(today.AddDate(0, 0, -1)).Format("2006-01-02")
	if from == "" {
		for i, k := range keys {
			if k == recent {
				keys = append([]string{k}, append(keys[:i], keys[i+1:]...)...)
				break
			}
		}
	}
	gaps := false
	for _, m := range keys {
		logging.Debug("summary_month_selected", "stat_month", m, "day_count", len(months[m]))
		days := months[m]
		if from == "" && m == recent && len(days) > 1 {
			days[0], days[len(days)-1] = days[len(days)-1], days[0]
		}
		for _, d := range days {
			if e = ctx.Err(); e != nil {
				return e
			}
			date := d.Format("2006-01-02")
			state, e := w.Store.state(ctx, "DAY", date)
			if e != nil {
				return e
			}
			if p, ok := parts[date]; !ok || !p.End.Equal(d.AddDate(0, 0, 1)) {
				logging.Warn("summary_coverage_gap", "summary_coverage", "stat_date", date, "reason", "source_partition_missing")
				state.Status = "GAP"
				state.ErrorCode = "source_partition_missing"
				if e = w.Store.saveState(ctx, state); e != nil {
					return e
				}
				if e = w.hourGap(ctx, date); e != nil {
					return e
				}
				gaps = true
				continue
			}
			ids, e := w.Store.notifications(ctx, date)
			if e != nil {
				return e
			}
			if state.Status != "SUCCEEDED" || state.SuccessID == "" || len(ids) > 0 || date == today.AddDate(0, 0, -1).Format("2006-01-02") || from != "" {
				if e = w.execute(ctx, "DAY", d, ids, nil, d, d.AddDate(0, 0, 1)); e != nil {
					return e
				}
				state, e = w.Store.state(ctx, "DAY", date)
				if e != nil {
					return e
				}
			}
			if e = w.hourly(ctx, parts, d, d.AddDate(0, 0, 1), state.SuccessID, from != ""); e != nil {
				return e
			}
		}
		month, _ := ParseDate(m)
		coverageStart := month
		collection, _ := ParseDate(w.Config.CollectionStartDate)
		if coverageStart.Before(collection) {
			coverageStart = collection
		}
		coverageEnd := month.AddDate(0, 1, 0)
		if coverageEnd.After(today) {
			coverageEnd = today
		}
		if !coverageEnd.After(coverageStart) {
			continue
		}
		versions := map[string]string{}
		complete := true
		for d := coverageStart; d.Before(coverageEnd); d = d.AddDate(0, 0, 1) {
			s, e := w.Store.state(ctx, "DAY", d.Format("2006-01-02"))
			if e != nil {
				return e
			}
			if s.Status != "SUCCEEDED" || s.SuccessID == "" {
				complete = false
				break
			}
			versions[s.Date] = s.SuccessID
		}
		state, e := w.Store.state(ctx, "MONTH", m)
		if e != nil {
			return e
		}
		if !complete {
			logging.Warn("summary_coverage_gap", "summary_coverage", "stat_month", m, "reason", "daily_coverage_missing")
			state.Status = "GAP"
			state.ErrorCode = "daily_coverage_missing"
			if e = w.Store.saveState(ctx, state); e != nil {
				return e
			}
			gaps = true
			continue
		}
		if state.Status != "SUCCEEDED" || state.SuccessID == "" || !reflect.DeepEqual(state.DailyVersions, versions) || state.CoverageEnd != coverageEnd.Format("2006-01-02") {
			if e = w.execute(ctx, "MONTH", month, nil, versions, coverageStart, coverageEnd); e != nil {
				return e
			}
		}
	}
	if gaps {
		return logging.WithCause("summary_coverage_gap", nil)
	}
	if from == "" && !now.Before(today.Add(time.Hour)) {
		if e = w.Guard.Check(ctx); e != nil {
			return e
		}
		if e = w.Store.saveState(ctx, State{Kind: "SCHEDULE", Date: statwindow.Date(today), Status: "SUCCEEDED", RefreshedAt: stamp()}); e != nil {
			return e
		}
	}
	logging.Info("summary_run_completed", "duration_ms", time.Since(started).Milliseconds())
	return nil
}
func (w *Worker) recover(ctx context.Context, today, cutoff time.Time) error {
	runs, e := w.Store.pending(ctx)
	if e != nil {
		return e
	}
	for _, r := range runs {
		logging.Info("summary_recovering", "refresh_id", r.ID, "period_type", r.Kind, "period_start", r.Date)
		d, e := ParseDate(r.Date)
		if e != nil {
			return e
		}
		view, partition, err := refreshTarget(r.Kind, d)
		if err != nil {
			return err
		}
		if r.View != view || r.Partition != partition {
			return logging.WithCause("invalid_run_target", nil)
		}
		if isHourly(r.Kind) {
			if err = validateHourWindow(r); err != nil {
				return err
			}
		}
		if d.After(today) || (d.Equal(today) && !isHourly(r.Kind)) {
			return logging.WithCause("pending_run_outside_window", nil)
		}
		if d.Before(cutoff) {
			tasks, e := w.Store.tasks(ctx, r.View)
			if e != nil {
				return e
			}
			for _, task := range tasks {
				if task["Status"] == "RUNNING" || task["Status"] == "PENDING" {
					return logging.WithCause("expired_refresh_in_progress", nil)
				}
			}
			r.Status = "FAILED"
			r.ErrorCode = "source_expired"
			if e = w.Store.saveRun(ctx, r); e != nil {
				return e
			}
			state, e := w.Store.state(ctx, r.Kind, r.Date)
			if e != nil {
				return e
			}
			state.Status = "EXPIRED"
			state.ErrorCode = "source_expired"
			state.ActiveID = ""
			if e = w.Store.saveState(ctx, state); e != nil {
				return e
			}
			continue
		}
		if r.Kind == "MONTH" {
			current, err := w.dailyInputsCurrent(ctx, r)
			if err != nil {
				return err
			}
			// Compare the covered days, not the first of the month: the first
			// collection month can legitimately have partial coverage.
			if !current || r.CoverageEnd <= w.Config.CollectionStartDate {
				if err = w.retireStaleMonth(ctx, r); err != nil {
					return err
				}
				continue
			}
		}
		if r.Kind == "DAY" {
			rows, e := w.Store.rows(ctx, "SELECT notification_id FROM "+w.Store.table("summary_mv_refresh_inputs")+" WHERE stat_date=? AND refresh_id=? ORDER BY notification_id", r.Date, r.ID)
			if e != nil {
				return e
			}
			ids := []string{}
			for _, v := range rows {
				ids = append(ids, v["notification_id"])
			}
			if len(ids) != r.InputCount || events.Tuple(ids) != r.InputDigest {
				if r.Submitted {
					return logging.WithCause("submitted_inputs_incomplete", nil)
				}
				r.Status = "FAILED"
				r.ErrorCode = "input_capture_incomplete"
				if e = w.Store.saveRun(ctx, r); e != nil {
					return e
				}
				continue
			}
		}
		if e = w.refresh(ctx, &r); e != nil {
			return w.failure(ctx, &r, e)
		}
		if e = w.finish(ctx, &r); e != nil {
			return w.failure(ctx, &r, e)
		}
	}
	return nil
}

// Migration 009 rebuilds the MVs and clears state, but retains the run ledger.
// Replaying a month against lost daily versions can never pass reconciliation.
func (w *Worker) retireStaleMonth(ctx context.Context, r Run) error {
	tasks, err := w.Store.tasks(ctx, r.View)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		switch task["Status"] {
		case "SUCCESS", "FAILED", "CANCELED", "CANCELLED":
		default:
			return logging.WithCause("unresolved_refresh_task", nil)
		}
	}
	state, err := w.Store.state(ctx, r.Kind, r.Date)
	if err != nil {
		return err
	}
	r.Status = "FAILED"
	r.ErrorCode = "stale_month_inputs"
	// Only release this run's state. Never replace a newer success or recreate
	// a state cleared by migration. Publish the terminal run last for recovery.
	if state.ActiveID == r.ID {
		state.Status = r.Status
		state.ErrorCode = r.ErrorCode
		state.ActiveID = ""
		if err = w.Guard.Check(ctx); err != nil {
			return err
		}
		if err = w.Store.saveState(ctx, state); err != nil {
			return err
		}
	}
	if err = w.Guard.Check(ctx); err != nil {
		return err
	}
	if err = w.Store.saveRun(ctx, r); err != nil {
		return err
	}
	logging.Warn("summary_stale_month_retired", "summary_recover", "refresh_id", r.ID, "period_start", r.Date, "coverage_start", r.CoverageStart, "coverage_end", r.CoverageEnd)
	return nil
}

func (w *Worker) checkDefinitions(ctx context.Context) error {
	for _, name := range summaryViews {
		rows, e := w.Store.rows(ctx, "SHOW CREATE MATERIALIZED VIEW "+w.Store.table(name))
		if e != nil {
			return e
		}
		if len(rows) != 1 {
			return logging.WithCause("summary_definition_missing", nil)
		}
		var ddl string
		for k, v := range rows[0] {
			if strings.Contains(strings.ToLower(k), "create") {
				ddl = v
			}
		}
		normalized := strings.Join(strings.Fields(strings.ToLower(ddl)), " ")
		if !strings.Contains(normalized, "on manual") || !strings.Contains(normalized, `"use_for_rewrite" = "false"`) {
			return logging.WithCause("summary_definition_must_be_manual", nil)
		}
	}
	return nil
}
func (w *Worker) purge(ctx context.Context, cutoff time.Time) error {
	// Recovery precedes purge, and no MV job may still be active.
	for _, v := range summaryViews {
		ts, e := w.Store.tasks(ctx, v)
		if e != nil {
			return e
		}
		for _, t := range ts {
			if t["Status"] == "RUNNING" || t["Status"] == "PENDING" {
				return logging.WithCause("purge_refresh_in_progress", nil)
			}
		}
	}
	for _, table := range []string{"events_raw", "ingest_rejections"} {
		if e := w.purgeTable(ctx, table, cutoff); e != nil {
			return e
		}
	}
	// Expire month states even when an outage left no corresponding raw partition.
	rows, e := w.Store.rows(ctx, "SELECT record_json FROM "+w.Store.table("summary_mv_refresh_state")+" WHERE period_start<? AND status<>'EXPIRED'", cutoff.Format("2006-01-02"))
	if e != nil {
		return e
	}
	for _, row := range rows {
		var s State
		if e = json.Unmarshal([]byte(row["record_json"]), &s); e != nil {
			return e
		}
		s.Status = "EXPIRED"
		if e = w.Store.saveState(ctx, s); e != nil {
			return e
		}
	}
	return nil
}

func (w *Worker) purgeTable(ctx context.Context, table string, cutoff time.Time) (result error) {
	ps, e := w.Store.partitions(ctx, table)
	if e != nil {
		return e
	}
	hasExpired := false
	for _, p := range ps {
		if !p.End.After(cutoff) {
			hasExpired = true
		}
	}
	if e = w.Guard.Check(ctx); e != nil {
		return e
	}
	if hasExpired {
		if e = w.Store.dynamic(ctx, table, false); e != nil {
			return e
		}
	}
	defer func() {
		restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if e := w.Guard.Check(restore); e != nil {
			if result == nil {
				result = e
			}
			return
		}
		if e := w.Store.dynamic(restore, table, true); e != nil && result == nil {
			result = e
		}
	}()

	for date, p := range ps {
		if p.End.After(cutoff) {
			continue
		}
		logging.Info("summary_expiring_partition", "table", table, "partition", p.Name)
		if !identifier.MatchString(p.Name) {
			return logging.WithCause("invalid_source_partition", nil)
		}
		if e = w.Guard.Check(ctx); e != nil {
			return e
		}
		// Expire reporting metadata before deleting source data. Keep audit/input facts.
		state, e := w.Store.state(ctx, "DAY", date)
		if e != nil {
			return e
		}
		state.Status = "EXPIRED"
		state.ErrorCode = ""
		if table == "events_raw" {
			for _, kind := range hourlyKinds {
				if e = w.Store.saveState(ctx, State{Kind: kind, Date: date, Status: "EXPIRED"}); e != nil {
					return e
				}
			}
			ids, e := w.Store.notifications(ctx, date)
			if e != nil {
				return e
			}
			if len(ids) > 0 {
				state.ErrorCode = "unprocessed_expired_notifications"
			}
			if e = w.Store.saveState(ctx, state); e != nil {
				return e
			}
		}
		if _, e = w.Store.exec(ctx, "ALTER TABLE "+w.Store.table(table)+" DROP PARTITION "+p.Name); e != nil {
			return e
		}
	}
	return nil
}
