package tokenquota

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"time"
)

const (
	CheckPath   = "/token-quotas/check"
	Allow       = "allow"
	MissingUser = "missing_user_id"
	Exhausted   = "quota_exhausted"
)

type CheckRequest struct {
	RequestHost     string `json:"request_host,omitempty"`
	APIKeyHash      string `json:"api_key_hash"`
	UserID          string `json:"user_id,omitempty"`
	UpstreamCluster string `json:"upstream_cluster"`
	StartedMS       int64  `json:"request_started_at_ms"`
}

type Decision struct {
	Decision          string `json:"decision"`
	RetryAfterSeconds int64  `json:"retry_after_seconds,omitempty"`
}

type Period struct {
	Start     string `json:"start,omitempty"`
	End       string `json:"end,omitempty"`
	MaxTokens int64  `json:"max_tokens"`
}

// UnmarshalJSON rejects missing limits, nulls and half-specified windows.
func (p *Period) UnmarshalJSON(data []byte) error {
	var fields struct {
		Start     *string `json:"start"`
		End       *string `json:"end"`
		MaxTokens *int64  `json:"max_tokens"`
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for name, value := range raw {
		if (name != "start" && name != "end" && name != "max_tokens") || string(value) == "null" {
			return errors.New("invalid period field")
		}
	}
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if fields.MaxTokens == nil || (fields.Start == nil) != (fields.End == nil) {
		return errors.New("max_tokens is required; start and end must be provided together")
	}
	*p = Period{MaxTokens: *fields.MaxTokens}
	if fields.Start != nil {
		if *fields.Start == "" || *fields.End == "" {
			return errors.New("start and end must use HH:mm")
		}
		p.Start, p.End = *fields.Start, *fields.End
	}
	return nil
}

type Rule struct {
	Service    string   `json:"service"`
	APIKeyHash string   `json:"api_key_hash"`
	Enabled    bool     `json:"enabled"`
	Periods    []Period `json:"periods"`
}

type Window struct {
	StartMS int64 `json:"window_start_ms"`
	EndMS   int64 `json:"window_end_ms"`
	Limit   int64 `json:"max_tokens"`
}

var zone = time.FixedZone("UTC+08:00", 8*3600)

func clockMinute(value string) (int, bool) {
	parsed, err := time.Parse("15:04", value)
	return parsed.Hour()*60 + parsed.Minute(), err == nil && parsed.Format("15:04") == value
}

func NormalizePeriods(periods []Period) error {
	if len(periods) == 0 || len(periods) > 1440 {
		return errors.New("periods must contain 1 to 1440 entries")
	}
	var covered [1440]bool
	for _, p := range periods {
		if p.MaxTokens < 0 {
			return errors.New("invalid max_tokens")
		}
		if p.Start == "" && p.End == "" && len(periods) == 1 {
			continue
		}
		start, validStart := clockMinute(p.Start)
		end, validEnd := clockMinute(p.End)
		if !validStart || !validEnd || start == end {
			return errors.New("start and end must be distinct HH:mm values")
		}
		for minute := start; minute != end; minute = (minute + 1) % 1440 {
			if covered[minute] {
				return errors.New("periods must not overlap")
			}
			covered[minute] = true
		}
	}
	sort.Slice(periods, func(i, j int) bool { return periods[i].Start < periods[j].Start })
	return nil
}

func FindWindow(v Rule, ms int64) (Window, bool) {
	if !v.Enabled {
		return Window{}, false
	}
	at := time.UnixMilli(ms).In(zone)
	day := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, zone)
	for _, period := range v.Periods {
		start, _ := clockMinute(period.Start)
		end, _ := clockMinute(period.End)
		from := day.Add(time.Duration(start) * time.Minute)
		to := day.Add(time.Duration(end) * time.Minute)
		if end <= start {
			to = to.AddDate(0, 0, 1)
			if at.Before(from) {
				from, to = from.AddDate(0, 0, -1), to.AddDate(0, 0, -1)
			}
		}
		if !at.Before(from) && at.Before(to) {
			return Window{from.UnixMilli(), to.UnixMilli(), period.MaxTokens}, true
		}
	}
	return Window{}, false
}

func Digest(parts ...string) string {
	hash := sha256.New()
	for _, part := range parts {
		var length [4]byte
		binary.BigEndian.PutUint32(length[:], uint32(len(part)))
		hash.Write(length[:])
		hash.Write([]byte(part))
	}
	return hex.EncodeToString(hash.Sum(nil))
}

type Charge struct {
	Service    string `json:"service"`
	APIKeyHash string `json:"api_key_hash"`
	UserID     string `json:"user_id"`
	Input      int64  `json:"input_tokens"`
	Output     int64  `json:"output_tokens"`
	Resolution string `json:"resolution"`
}
