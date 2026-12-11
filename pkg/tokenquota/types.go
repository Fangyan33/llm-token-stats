package tokenquota

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"sort"
	"strconv"
	"time"
)

const (
	CheckPath   = "/token-quotas/check"
	Allow       = "allow"
	MissingUser = "missing_user_id"
	Exhausted   = "quota_exhausted"
)

type CheckRequest struct {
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

type Rule struct {
	Service     string   `json:"service"`
	APIKeyHash  string   `json:"api_key_hash"`
	Revision    int64    `json:"revision"`
	Enabled     bool     `json:"enabled"`
	EffectiveMS int64    `json:"effective_at_ms"`
	Periods     []Period `json:"periods"`
}

type Version struct {
	Rule
	ScheduleStartMS int64 `json:"schedule_start_ms"`
}

type Window struct {
	Revision int64 `json:"revision"`
	StartMS  int64 `json:"window_start_ms"`
	EndMS    int64 `json:"window_end_ms"`
	Limit    int64 `json:"max_tokens"`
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

func SameSchedule(a, b []Period) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Start != b[i].Start || a[i].End != b[i].End {
			return false
		}
	}
	return true
}

func FindWindow(v Version, ms int64) (Window, bool) {
	if !v.Enabled || ms < v.EffectiveMS {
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
			return Window{v.Revision, max(from.UnixMilli(), v.ScheduleStartMS), to.UnixMilli(), period.MaxTokens}, true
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

func Account(service, keyHash, user string, windowStartMS int64) string {
	return Digest(Digest(service, keyHash), user, strconv.FormatInt(windowStartMS, 10))
}

type Charge struct {
	Service      string `json:"service"`
	APIKeyHash   string `json:"api_key_hash"`
	UserID       string `json:"user_id"`
	Input        int64  `json:"input_tokens"`
	Output       int64  `json:"output_tokens"`
	Resolution   string `json:"resolution"`
	Revision     int64  `json:"rule_revision,omitempty"`
	StartMS      int64  `json:"window_start_ms,omitempty"`
	EndMS        int64  `json:"window_end_ms,omitempty"`
	ChargeDigest string `json:"charge_digest,omitempty"`
}

func (c Charge) Resolve(window Window, started int64) Charge {
	c.Resolution, c.Revision, c.StartMS, c.EndMS = "resolved", window.Revision, window.StartMS, window.EndMS
	c.ChargeDigest = Digest("charge-v1", Account(c.Service, c.APIKeyHash, c.UserID, c.StartMS),
		strconv.FormatInt(c.EndMS, 10), strconv.FormatInt(started, 10), strconv.FormatInt(c.Input, 10), strconv.FormatInt(c.Output, 10))
	return c
}
