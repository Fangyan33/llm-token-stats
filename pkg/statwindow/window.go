// Package statwindow defines the shared Beijing business calendar.
package statwindow

import (
	"time"
	_ "time/tzdata" // Minimal runtime images need not provide a system zoneinfo database.
)

const Zone = "Asia/Shanghai"

var location = func() *time.Location {
	loc, err := time.LoadLocation(Zone)
	if err != nil {
		panic(err) // Zone is fixed and its data is embedded in the executable.
	}
	return loc
}()

func Location() *time.Location { return location }

func Date(t time.Time) string { return t.In(location).Format("2006-01-02") }

func Stamp(t time.Time) string { return t.In(location).Format("2006-01-02 15:04:05.000") }

func ParseDate(s string) (time.Time, error) {
	return time.ParseInLocation("2006-01-02", s, location)
}

func Day(t time.Time) time.Time {
	t = t.In(location)
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, location)
}
func Month(t time.Time) time.Time {
	t = t.In(location)
	return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, location)
}

// Start retains twelve complete calendar months plus the current month.
func Start(now time.Time) time.Time { return Month(now).AddDate(0, -12, 0) }
