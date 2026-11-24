package consumer

import (
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestBatchUsesBeijingDatesWithoutChangingEventTimestamps(t *testing.T) {
	base := *batch(t).Events[0]
	for _, tc := range []struct{ instant, date, stamp string }{
		{"2026-11-22T15:59:59.999Z", "2026-11-22", "2026-11-22 23:59:59.999"},
		{"2026-11-22T16:00:00Z", "2026-11-23", "2026-11-23 00:00:00.000"},
		{"2026-12-31T16:00:00Z", "2027-01-01", "2027-01-01 00:00:00.000"},
	} {
		t.Run(tc.instant, func(t *testing.T) {
			now, _ := time.Parse(time.RFC3339Nano, tc.instant)
			e := base
			e.RequestStartedAtMs = now.UnixMilli()
			e.RequestFinishedAtMs = events.Ptr(now.UnixMilli())
			payload, err := events.Canonical(&e)
			if err != nil {
				t.Fatal(err)
			}
			cfg := config.Consumer{Bytes: 4 << 20, AcceptedConfigs: []string{e.ConfigVersion}}
			record := &kgo.Record{Topic: "calendar", Key: []byte(e.ObservationID), Value: payload, Timestamp: now}
			got, err := Freeze([]*kgo.Record{record}, cfg, now)
			if err != nil || len(got.Raw) != 1 {
				t.Fatalf("valid boundary event rejected: %v", err)
			}
			if got.Raw[0]["request_date"] != tc.date || got.At != tc.stamp || len(got.Dates[tc.date]) != 1 {
				t.Fatal("raw date, dirty notification and audit time disagree")
			}
			if got.Raw[0]["event_json"] != string(payload) || got.Events[0].RequestStartedAtMs != now.UnixMilli() {
				t.Fatal("business date conversion changed the canonical event")
			}
			record.Value = []byte("{")
			rejected, err := Freeze([]*kgo.Record{record}, cfg, now)
			if err != nil || len(rejected.Rejected) != 1 || rejected.Rejected[0]["kafka_record_date"] != tc.date || rejected.Rejected[0]["kafka_record_at"] != tc.stamp {
				t.Fatalf("rejected event calendar mismatch: %v", err)
			}
		})
	}
}

func TestEventRetentionStartsAtBeijingMonthBoundary(t *testing.T) {
	base := *batch(t).Events[0]
	now, _ := time.Parse(time.RFC3339, "2026-09-30T17:00:00Z") // October 1, 01:00 Beijing.
	cutoff, _ := time.Parse(time.RFC3339, "2025-09-30T16:00:00Z")
	for _, delta := range []int64{-1, 0} {
		e := base
		e.RequestStartedAtMs = cutoff.UnixMilli() + delta
		e.RequestFinishedAtMs = events.Ptr(e.RequestStartedAtMs + 1000)
		payload, err := events.Canonical(&e)
		if err != nil {
			t.Fatal(err)
		}
		_, err = events.Decode(payload, []byte(e.ObservationID), now)
		if (err == nil) != (delta == 0) {
			t.Fatalf("wrong calendar retention at offset %d: %v", delta, err)
		}
	}
}
