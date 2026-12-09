package models

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

type Period struct {
	Start         string `json:"start,omitempty"`
	End           string `json:"end,omitempty"`
	MaxConcurrent int    `json:"max_concurrent"`
}

func (p *Period) UnmarshalJSON(data []byte) error {
	if err := validateConfigFields(data, "start", "end", "max_concurrent"); err != nil {
		return err
	}
	var fields struct {
		Start         *string `json:"start"`
		End           *string `json:"end"`
		MaxConcurrent *int    `json:"max_concurrent"`
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if fields.MaxConcurrent == nil {
		return fmt.Errorf("max_concurrent is required for each period")
	}
	if (fields.Start == nil) != (fields.End == nil) {
		return fmt.Errorf("start and end must be provided together")
	}
	*p = Period{MaxConcurrent: *fields.MaxConcurrent}
	if fields.Start != nil {
		if *fields.Start == "" || *fields.End == "" {
			return fmt.Errorf("start and end must use HH:mm")
		}
		p.Start, p.End = *fields.Start, *fields.End
	}
	return nil
}

func ValidatePeriods(periods []Period) error {
	if len(periods) == 0 {
		return fmt.Errorf("periods must contain at least one period")
	}
	const day = 24 * 60
	type interval struct{ start, end int }
	windows := make([]interval, 0, len(periods)+1)
	for _, period := range periods {
		if period.MaxConcurrent < 0 {
			return ErrInvalidLimit
		}
		if period.Start == "" && period.End == "" {
			windows = append(windows, interval{0, day})
			continue
		}
		start, startErr := time.Parse("15:04", period.Start)
		end, endErr := time.Parse("15:04", period.End)
		if startErr != nil || endErr != nil || start.Format("15:04") != period.Start || end.Format("15:04") != period.End {
			return fmt.Errorf("start and end must use HH:mm")
		}
		from, to := start.Hour()*60+start.Minute(), end.Hour()*60+end.Minute()
		if from == to {
			return fmt.Errorf("start and end must differ")
		}
		if from > to {
			if to > 0 {
				windows = append(windows, interval{0, to})
			}
			to = day
		}
		windows = append(windows, interval{from, to})
	}
	sort.Slice(windows, func(i, j int) bool { return windows[i].start < windows[j].start })
	for i := 1; i < len(windows); i++ {
		if windows[i].start < windows[i-1].end {
			return fmt.Errorf("periods must not overlap")
		}
	}
	return nil
}
