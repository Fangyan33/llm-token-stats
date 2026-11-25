package doris

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/Fangyan33/llm-token-stats/internal/config"
)

type keyConnector struct {
	absentTransaction
	queries *[]string
	fail    bool
}

func (c keyConnector) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c keyConnector) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	*c.queries = append(*c.queries, q)
	return &keyRows{fail: c.fail}, nil
}

type keyRows struct {
	absentTransaction
	read bool
	fail bool
}

func (*keyRows) Columns() []string { return []string{"date", "id"} }
func (r *keyRows) Next(v []driver.Value) error {
	if r.read {
		if r.fail {
			return errors.New("injected_read_failure")
		}
		return io.EOF
	}
	r.read = true
	v[0] = "2026-11-24"
	v[1] = "a"
	return nil
}
func TestMissingRowsPreservesPairedKeysAndReadFailures(t *testing.T) {
	for _, fail := range []bool{false, true} {
		queries := []string{}
		db := sql.OpenDB(keyConnector{queries: &queries, fail: fail})
		defer db.Close()
		s := &Store{DB: db, Cfg: config.Doris{Database: "metering"}}
		rows := []map[string]any{{"stat_date": "2026-11-24", "notification_id": "a"}, {"stat_date": "2026-11-25", "notification_id": "b"}}
		missing, err := s.MissingRows(t.Context(), "summary_dirty_notifications", rows)
		if fail {
			if err == nil || missing != nil {
				t.Fatal("partial query mistaken for complete evidence")
			}
			continue
		}
		if err != nil || len(missing) != 1 || missing[0]["notification_id"] != "b" {
			t.Fatal(missing, err)
		}
		if len(queries) != 1 || !strings.Contains(queries[0], "CAST(`stat_date` AS STRING)") || strings.Contains(queries[0], "`stat_date` IN") {
			t.Fatal("key pairing or date conversion lost", queries)
		}
	}
}
