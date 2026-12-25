package summaryworker

import (
	"context"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
)

const hourLayout = "2006-01-02 15:04:05"

const requestHour = "REQ_HOUR"

var hourlyKinds = []string{"HOUR", requestHour}

func isHourly(kind string) bool {
	return kind == "HOUR" || kind == requestHour
}

func validateHourWindow(r Run) error {
	day, err := ParseDate(r.Date)
	if err != nil || r.CoverageStart != day.Format(hourLayout) {
		return logging.WithCause("invalid_hourly_coverage", nil)
	}
	end, err := time.ParseInLocation(hourLayout, r.CoverageEnd, statwindow.Location())
	next := day.AddDate(0, 0, 1)
	if err != nil || !end.After(day) || end.After(next) || !end.Equal(end.Truncate(time.Hour)) {
		return logging.WithCause("invalid_hourly_coverage", nil)
	}
	if len(r.DailyVersions) > 0 && (len(r.DailyVersions) != 1 || r.DailyVersions[r.Date] == "" || !end.Equal(next)) {
		return logging.WithCause("invalid_hourly_coverage", nil)
	}
	return nil
}

func (w *Worker) hourGap(ctx context.Context, date string) error {
	for _, kind := range hourlyKinds {
		s, err := w.Store.state(ctx, kind, date)
		if err != nil {
			return err
		}
		s.Status = "GAP"
		s.ErrorCode = "source_partition_missing"
		if err := w.Store.saveState(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

// A midnight close has no DAY version yet. Reconcile it after the daily run.
func (w *Worker) hourly(ctx context.Context, parts map[string]Partition, day, end time.Time, version string, force bool) error {
	date := statwindow.Date(day)
	if p, ok := parts[date]; !ok || !p.End.Equal(day.AddDate(0, 0, 1)) {
		if err := w.hourGap(ctx, date); err != nil {
			return err
		}
		return logging.WithCause("summary_coverage_gap", nil)
	}
	var versions map[string]string
	if version != "" {
		versions = map[string]string{date: version}
	}
	for _, kind := range hourlyKinds {
		if !force {
			s, err := w.Store.state(ctx, kind, date)
			if err != nil {
				return err
			}
			if s.Status == "SUCCEEDED" && s.SuccessID != "" && s.CoverageEnd == end.Format(hourLayout) && (version == "" || s.DailyVersions[date] == version) {
				continue
			}
		}
		if err := w.execute(ctx, kind, day, nil, versions, day, end); err != nil {
			return err
		}
	}
	return nil
}

// Compare closed days to the request source. Today's partition is still
// changing during a refresh, so only check its row and window invariants.
func (w *Worker) validateRequestHours(ctx context.Context, r Run) error {
	const dimensions = "cluster_name,deployment_environment,user_id,customer_id,provider_id,api_key_id,service_id,service_name,customer_name,provider_name,model,http_status,business_outcome,response_streaming"
	const hour = "HOURS_ADD(CAST(request_date AS DATETIME), (request_started_at_ms DIV 3600000 + 8) % 24)"
	source := "SELECT " + hour + " AS request_hour," + dimensions + ",COUNT(*) AS request_count FROM " + w.Store.table("request_statistics") + " WHERE request_date=? AND has_conflict=0 GROUP BY " + hour + "," + dimensions
	target := "SELECT request_hour," + dimensions + ",request_count FROM " + w.Store.table(r.View) + " WHERE request_date=?"
	q := "SELECT COUNT(*) FROM ((" + source + " EXCEPT " + target + ") UNION ALL (" + target + " EXCEPT " + source + ")) differences"
	var count int
	if err := w.Store.DB.QueryRowContext(ctx, q, r.Date, r.Date, r.Date, r.Date).Scan(&count); err != nil {
		return err
	}
	if count != 0 {
		return logging.WithFields("request_hourly_mismatch", nil, "view", r.View, "partition", r.Partition, "difference_count", count)
	}
	return nil
}
