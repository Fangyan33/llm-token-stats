package statwindow

import (
	"testing"
	"time"
)

func TestCalendarWindow(t *testing.T) {
	for _, tc := range []struct{ now, start string }{{"2026-10-28T23:59:59Z", "2025-10-01"}, {"2026-11-01T00:00:00Z", "2025-11-01"}, {"2024-02-29T12:00:00Z", "2023-02-01"}, {"2025-01-01T00:00:00+08:00", "2024-01-01"}, {"2026-12-31T15:59:59.999Z", "2025-12-01"}, {"2026-12-31T16:00:00Z", "2026-01-01"}} {
		t.Run(tc.now, func(t *testing.T) {
			now, e := time.Parse(time.RFC3339, tc.now)
			if e != nil {
				t.Fatal(e)
			}
			if got := Start(now).Format("2006-01-02"); got != tc.start {
				t.Fatalf("%s != %s", got, tc.start)
			}
		})
	}
}

func TestBeijingMidnightAndDateParsing(t *testing.T) {
	for _, tc := range []struct{ instant, date string }{
		{"2026-11-22T15:59:59.999Z", "2026-11-22"},
		{"2026-11-22T16:00:00Z", "2026-11-23"},
		{"2026-11-30T16:00:00Z", "2026-12-01"},
		{"2026-12-31T16:00:00Z", "2027-01-01"},
		{"2024-02-28T16:00:00Z", "2024-02-29"},
		{"2024-02-29T16:00:00Z", "2024-03-01"},
	} {
		t.Run(tc.instant, func(t *testing.T) {
			instant, err := time.Parse(time.RFC3339Nano, tc.instant)
			if err != nil {
				t.Fatal(err)
			}
			for _, offset := range []int{0, -8 * 3600, 8 * 3600} {
				input := instant.In(time.FixedZone("input", offset))
				if Date(input) != tc.date || Day(input).Format("2006-01-02") != tc.date {
					t.Fatalf("wrong business day for %s", input)
				}
				midnight, err := ParseDate(tc.date)
				if err != nil || !Day(input).Equal(midnight) || midnight.Location() != Location() {
					t.Fatalf("inconsistent midnight: %v %v", midnight, err)
				}
			}
		})
	}
	instant, _ := time.Parse(time.RFC3339Nano, "2026-11-22T16:00:00.123Z")
	if got := Stamp(instant); got != "2026-11-23 00:00:00.123" {
		t.Fatal(got)
	}
	for _, invalid := range []string{"2026-02-29", "2026-11-2", "2026-11-22Z"} {
		if _, err := ParseDate(invalid); err == nil {
			t.Fatalf("accepted invalid date %s", invalid)
		}
	}
}
