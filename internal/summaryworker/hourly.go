package summaryworker

import (
	"context"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
)

const hourLayout = "2006-01-02 15:04:05"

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
	s, err := w.Store.state(ctx, "HOUR", date)
	if err != nil {
		return err
	}
	s.Status = "GAP"
	s.ErrorCode = "source_partition_missing"
	return w.Store.saveState(ctx, s)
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
	if !force {
		s, err := w.Store.state(ctx, "HOUR", date)
		if err != nil {
			return err
		}
		if s.Status == "SUCCEEDED" && s.SuccessID != "" && s.CoverageEnd == end.Format(hourLayout) && (version == "" || s.DailyVersions[date] == version) {
			return nil
		}
	}
	var versions map[string]string
	if version != "" {
		versions = map[string]string{date: version}
	}
	return w.execute(ctx, "HOUR", day, nil, versions, day, end)
}
