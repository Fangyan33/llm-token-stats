package events

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/identitylookup"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"github.com/Fangyan33/llm-token-stats/pkg/requesthost"
	"github.com/Fangyan33/llm-token-stats/pkg/requestmeta"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
	"github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"
	"math"
	"sort"
	"time"
)

const MaxBytes = 32768

func Ptr[T any](v T) *T    { return &v }
func Hash(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func Tuple(v any) string   { b, _ := json.Marshal(v); return Hash(b) }
func Canonical(e *Event) ([]byte, error) {
	copy := *e
	if copy.RequestHeaders == nil {
		copy.RequestHeaders = map[string]string{}
	}
	b, err := json.Marshal(&copy)
	if err != nil || len(b) > MaxBytes {
		return nil, errors.New("event_size")
	}
	return b, nil
}
func IdentityHash(e *Event) string {
	return Tuple([]any{e.ServiceID, e.ProviderID, e.ApiKeyID, e.CustomerID, e.IdentityStatus, e.ConfigVersion, e.GatewayInstanceID, e.AdapterID, e.XRequestID, e.LogicalRequestID, e.ClusterName, e.DeploymentEnvironment, e.MappingStatus, e.MappingVersion, e.CustomerMappingStatus, e.CustomerMappingVersion, e.UserID})
}
func Decode(b, key []byte, now time.Time) (*Event, error) {
	if len(b) > MaxBytes {
		return nil, errors.New("event_size")
	}
	var obj map[string]any
	if strictjson.Decode(b, &obj) != nil {
		return nil, errors.New("event_json")
	}
	if v, ok := obj["schema_version"].(json.Number); ok {
		if n, err := v.Int64(); err == nil && n > 0 && n != SchemaVersion {
			return nil, errors.New("unknown_schema")
		}
	}
	if err := check(obj, schema); err != nil {
		return nil, err
	}
	var e Event
	if strictjson.Decode(b, &e) != nil {
		return nil, errors.New("event_json")
	}
	if !validQuota(&e) {
		return nil, errors.New("event_quota_charge")
	}
	if !requestmeta.Valid(e.UserID, e.UserAgent, e.RequestHeaders) {
		return nil, errors.New("event_request_headers")
	}
	if string(key) != e.ObservationID {
		return nil, errors.New("event_id")
	}
	suffix := ":usage"
	if e.EventType == "request_started" {
		suffix = ":start"
	}
	if e.EventID != e.ObservationID+suffix {
		return nil, errors.New("event_id")
	}
	if !now.IsZero() {
		date := statwindow.Date(time.UnixMilli(e.RequestStartedAtMs))
		if e.RequestStartedAtMs > now.UnixMilli()+300000 || date < statwindow.Start(now).Format("2006-01-02") {
			return nil, errors.New("event_time")
		}
	}
	if !config.Environment(e.DeploymentEnvironment) || !mappingValid(&e) {
		return nil, errors.New("event_mapping")
	}
	known := e.ApiKeyID != nil && e.CustomerID != nil && (e.CustomerMappingStatus == "mapped" || e.CustomerMappingStatus == "auth")
	if (e.IdentityStatus == "known") != known || !known && !Has(e.AnomalyCodes, "identity_invalid") {
		return nil, errors.New("event_identity")
	}
	if !sort.StringsAreSorted(e.AnomalyCodes) {
		return nil, errors.New("event_anomaly_order")
	}
	if err := RawValid(e.RawUsageJSON); err != nil {
		return nil, err
	}
	if _, err := Canonical(&e); err != nil {
		return nil, err
	}
	if !timingValid(&e) {
		return nil, errors.New("event_timing")
	}
	if e.EventType == "request_started" {
		if !requestUsageValid(&e) {
			return nil, errors.New("event_request_usage")
		}
		return &e, nil
	}
	for _, t := range Tokens(e.Usage) {
		if t.Source == "estimated" {
			return nil, errors.New("event_response_estimate")
		}
	}
	if !e.TerminalObserved && (!Has(e.AnomalyCodes, "missing_end") || *e.ObservationStatus == "complete" || *e.BusinessOutcome == "response_complete") {
		return nil, errors.New("event_terminal")
	}
	if e.RequestFinishedAtMs != nil && *e.RequestFinishedAtMs < e.RequestStartedAtMs && !Has(e.AnomalyCodes, "clock_anomaly") {
		return nil, errors.New("event_clock")
	}
	expected, conflict := Status(e.Usage)
	if e.UsageStatus == "conflict" {
		if !Has(e.AnomalyCodes, "usage_conflict") || e.UsageEligible {
			return nil, errors.New("event_usage_conflict")
		}
	} else if conflict || e.UsageStatus != expected || Has(e.AnomalyCodes, "usage_conflict") {
		return nil, errors.New("event_usage_state")
	}
	if e.UsageStatus == "unknown" && !Has(e.AnomalyCodes, "missing_usage") {
		return nil, errors.New("event_missing_usage")
	}
	for _, a := range e.AnomalyCodes {
		if e.UsageEligible && a != "invalid_model" && a != "identity_invalid" {
			return nil, errors.New("event_eligible")
		}
		if *e.ObservationStatus == "complete" && Has([]string{"missing_end", "protocol_error", "protocol_incomplete", "parse_limit", "transport_lost", "observation_timeout"}, a) {
			return nil, errors.New("event_complete")
		}
	}
	return &e, nil
}

func requestUsageValid(e *Event) bool {
	if e.Usage == nil {
		return e.UsageStatus == "not_applicable"
	}
	input := e.Usage.InputTokens
	want := "unknown"
	if input.Value != nil {
		if input.Source != "estimated" {
			return false
		}
		want = "partial"
	} else if input.Source != "unknown" {
		return false
	}
	for _, t := range Tokens(e.Usage)[1:] {
		if t.Value != nil || t.Source != "unknown" {
			return false
		}
	}
	return e.UsageStatus == want
}
func Has(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}
func Add(xs []string, x string) []string {
	if !Has(xs, x) {
		xs = append(xs, x)
		sort.Strings(xs)
	}
	return xs
}
func Unknown() *Usage {
	u := &Usage{}
	for _, t := range Tokens(u) {
		t.Source = "unknown"
	}
	return u
}
func Tokens(u *Usage) []*Token {
	return []*Token{&u.InputTokens, &u.OutputTokens, &u.CachedReadTokens, &u.CachedWriteTokens, &u.ReasoningTokens, &u.ReportedTotalTokens}
}
func Status(u *Usage) (string, bool) {
	s := "unknown"
	for _, t := range Tokens(u) {
		if t.Value != nil {
			s = "partial"
		}
	}
	i, o := u.InputTokens.Value, u.OutputTokens.Value
	if i != nil && o != nil {
		s = "known"
	}
	bad := false
	for _, p := range [][2]*int64{{u.CachedReadTokens.Value, i}, {u.CachedWriteTokens.Value, i}, {u.ReasoningTokens.Value, o}} {
		bad = bad || p[0] != nil && p[1] != nil && *p[0] > *p[1]
	}
	a, b := u.CachedReadTokens.Value, u.CachedWriteTokens.Value
	if a != nil && b != nil && i != nil {
		bad = bad || *a > math.MaxInt64-*b || *a+*b > *i
	}
	if i != nil && o != nil {
		if *i > math.MaxInt64-*o {
			bad = true
		} else if u.ReportedTotalTokens.Value != nil {
			bad = bad || *i+*o != *u.ReportedTotalTokens.Value
		}
	}
	return s, bad
}
func RawValid(s string) error {
	if len(s) > 4096 {
		return errors.New("raw_usage")
	}
	var m map[string]json.RawMessage
	if strictjson.Decode([]byte(s), &m) != nil || m == nil {
		return errors.New("raw_usage")
	}
	for k, b := range m {
		switch k {
		case "prompt_tokens", "completion_tokens", "total_tokens":
			var n int64
			if json.Unmarshal(b, &n) != nil || bytes.Equal(bytes.TrimSpace(b), []byte("null")) || n < 0 {
				return errors.New("raw_usage")
			}
		case "prompt_tokens_details", "completion_tokens_details":
			var d map[string]json.RawMessage
			if json.Unmarshal(b, &d) != nil || d == nil {
				return errors.New("raw_usage")
			}
			for key, v := range d {
				if !(k == "prompt_tokens_details" && (key == "cached_tokens" || key == "cache_write_tokens") || k == "completion_tokens_details" && key == "reasoning_tokens") {
					return errors.New("raw_usage")
				}
				var n int64
				if json.Unmarshal(v, &n) != nil || bytes.Equal(bytes.TrimSpace(v), []byte("null")) || n < 0 {
					return errors.New("raw_usage")
				}
			}
		default:
			return errors.New("raw_usage")
		}
	}
	return nil
}

func mappingValid(e *Event) bool {
	for _, n := range []*string{e.ServiceName, e.ProviderName, e.CustomerName} {
		if n != nil && !identitylookup.ValidName(*n) {
			return false
		}
	}
	if e.RequestHost != nil && (*e.RequestHost == "" || requesthost.Normalize(*e.RequestHost) != *e.RequestHost) {
		return false
	}
	if e.MappingStatus == "local" {
		if e.MappingVersion == nil || e.ServiceName == nil || upstreamservice.ValidateService(*e.ServiceName, 1) != nil {
			return false
		}
		if e.ServiceID != nil || e.ProviderID != nil || e.ProviderName != nil {
			if e.ServiceID == nil || e.ProviderID == nil || e.ProviderName == nil || !identitylookup.ValidID(*e.ServiceID) || !identitylookup.ValidID(*e.ProviderID) {
				return false
			}
		}
	} else if e.MappingStatus == "mapped" {
		if e.RequestHost == nil || e.ServiceID == nil || e.ProviderID == nil || e.MappingVersion == nil || e.ServiceName == nil || e.ProviderName == nil {
			return false
		}
	} else if e.ServiceID != nil || e.ProviderID != nil || e.MappingVersion != nil || e.ServiceName != nil || e.ProviderName != nil {
		return false
	}
	if e.MappingStatus == "invalid_host" && e.RequestHost != nil || e.MappingStatus != "invalid_host" && e.MappingStatus != "local" && e.RequestHost == nil {
		return false
	}
	if e.CustomerMappingStatus == "mapped" || e.CustomerMappingStatus == "auth" {
		if e.ApiKeyID == nil || e.CustomerID == nil || e.CustomerMappingVersion == nil || e.CustomerName == nil {
			return false
		}
	} else if e.CustomerID != nil || e.CustomerMappingVersion != nil || e.CustomerName != nil {
		return false
	} else if e.ApiKeyID != nil && (e.CustomerMappingStatus == "invalid_api_key" || !credentials.ValidAPIKeyHash(*e.ApiKeyID)) {
		return false
	}
	return true
}

// Timing metadata is optional; invalid clocks degrade in Observer before emit.
func timingValid(e *Event) bool {
	if e.EventType == "request_started" && (e.ResponseStreaming != nil || e.FirstOutputElapsedUS != nil || e.LastOutputElapsedUS != nil) {
		return false
	}
	if e.FirstOutputElapsedUS != nil {
		if e.ResponseStreaming == nil || !*e.ResponseStreaming || *e.FirstOutputElapsedUS < 0 {
			return false
		}
	}
	if e.LastOutputElapsedUS != nil {
		if e.FirstOutputElapsedUS == nil || *e.LastOutputElapsedUS < *e.FirstOutputElapsedUS {
			return false
		}
	}
	return true
}

func validQuota(e *Event) bool {
	c := e.QuotaCharge
	if c == nil {
		return true
	}
	if e.EventType != "usage_observed" || e.Usage == nil || e.Usage.InputTokens.Value == nil ||
		e.Usage.OutputTokens.Value == nil || e.Usage.InputTokens.Source != "reported" ||
		e.Usage.OutputTokens.Source != "reported" || c.Input != *e.Usage.InputTokens.Value ||
		c.Output != *e.Usage.OutputTokens.Value || c.Input < 0 || c.Output < 0 || c.Input > math.MaxInt64-c.Output ||
		!credentials.ValidAPIKeyHash(c.APIKeyHash) || !upstreamservice.ValidQuotaService(c.Service) ||
		!requestmeta.Value(c.UserID, 512) {
		return false
	}
	if _, conflict := Status(e.Usage); conflict || e.UsageStatus == "conflict" {
		return false
	}
	return c.Resolution == "pending_rule"
}
