package summaryworker

import (
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"github.com/go-sql-driver/mysql"
)

func TestConnectionConfigRespectsDSNTimeouts(t *testing.T) {
	for _, tc := range []struct {
		name, params         string
		connect, read, write time.Duration
	}{
		{"defaults", "", 5 * time.Second, 30 * time.Second, 30 * time.Second},
		{"connect_only", "timeout=11s", 11 * time.Second, 30 * time.Second, 30 * time.Second},
		{"read_only", "readTimeout=2m", 5 * time.Second, 2 * time.Minute, 30 * time.Second},
		{"write_only", "writeTimeout=17s", 5 * time.Second, 30 * time.Second, 17 * time.Second},
		{"all_explicit", "timeout=10s&readTimeout=41s&writeTimeout=10s", 10 * time.Second, 41 * time.Second, 10 * time.Second},
		{"connect_zero", "timeout=0s", 0, 30 * time.Second, 30 * time.Second},
		{"read_zero", "readTimeout=0s", 5 * time.Second, 0, 30 * time.Second},
		{"write_zero", "writeTimeout=0s", 5 * time.Second, 30 * time.Second, 0},
		{"mixed", "timeout=12s&readTimeout=0s", 12 * time.Second, 0, 30 * time.Second},
		{"all_zero", "timeout=0s&readTimeout=0s&writeTimeout=0s", 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A password may contain '?' and '/', before the database separator.
			dsn := "synthetic:private?/secret@tcp(localhost:9030)/metering"
			if tc.params != "" {
				dsn += "?" + tc.params
			}
			t.Setenv("TEST_SUMMARY_DSN", dsn)
			d, err := connectionConfig(config.Doris{Database: "metering", DSNEnv: "TEST_SUMMARY_DSN"})
			if err != nil {
				t.Fatal(err)
			}
			// Check the configuration passed to database/sql after serialization.
			d, err = mysql.ParseDSN(d.FormatDSN())
			if err != nil {
				t.Fatal(err)
			}
			if d.Timeout != tc.connect || d.ReadTimeout != tc.read || d.WriteTimeout != tc.write {
				t.Fatalf("timeouts = %v/%v/%v, want %v/%v/%v", d.Timeout, d.ReadTimeout, d.WriteTimeout, tc.connect, tc.read, tc.write)
			}
			if d.User != "synthetic" || d.Passwd != "private?/secret" || d.DBName != "metering" ||
				d.Params["time_zone"] != "'Asia/Shanghai'" || !d.InterpolateParams {
				t.Fatal("connection configuration changed credentials, database, time zone or interpolation")
			}
		})
	}
}

func TestOpenRejectsMalformedTimeoutWithoutLeakingDSN(t *testing.T) {
	for _, name := range []string{"timeout", "readTimeout", "writeTimeout"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("TEST_SUMMARY_DSN", "synthetic:private-password@tcp(localhost:9030)/metering?"+name+"=private-invalid-duration")
			store, err := Open(config.Doris{Database: "metering", DSNEnv: "TEST_SUMMARY_DSN"})
			report := configdiag.Find(err)
			if store != nil || report == nil || report.Issues[0].Reason != "invalid_dsn" {
				t.Fatalf("expected invalid DSN diagnostic, got %v", err)
			}
			fields := err.Error() + strings.Join(report.Issues[0].Fields(), " ")
			if strings.Contains(fields, "private-") || report.Cause != nil {
				t.Fatal("DSN or driver error leaked")
			}
		})
	}
}
