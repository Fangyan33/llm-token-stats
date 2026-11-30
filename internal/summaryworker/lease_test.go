package summaryworker

import (
	"testing"
	"time"
)

func TestFormatLeaseTime(t *testing.T) {
	tests := []struct {
		name        string
		nanoseconds int
		want        string
	}{
		{"submicrosecond precision", 123456789, "2026-11-30T04:00:00.123456Z"},
		{"trailing zero", 123450000, "2026-11-30T04:00:00.123450Z"},
		{"whole second", 0, "2026-11-30T04:00:00.000000Z"},
	}
	beijing := time.FixedZone("UTC+8", 8*60*60)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stamp := time.Date(2026, time.November, 30, 12, 0, 0, tt.nanoseconds, beijing)
			if got := formatLeaseTime(stamp); got != tt.want {
				t.Fatalf("formatLeaseTime(%s) = %q, want %q", stamp, got, tt.want)
			}
		})
	}
}
