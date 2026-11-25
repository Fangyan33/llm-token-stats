package config

import (
	"testing"

	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
	"github.com/go-sql-driver/mysql"
)

func TestDorisBusinessTimeZoneOverridesServerAndDSNDefaults(t *testing.T) {
	for _, suffix := range []string{"", "?time_zone=%27%2B00%3A00%27", "?loc=UTC&time_zone=%27Asia%2FShanghai%27"} {
		t.Run(suffix, func(t *testing.T) {
			t.Setenv("TEST_CALENDAR_DSN", "synthetic:secret@tcp(localhost:9030)/metering"+suffix)
			c, err := (Doris{Database: "metering", DSNEnv: "TEST_CALENDAR_DSN"}).ParseDSN("test")
			if err != nil {
				t.Fatal(err)
			}
			c, err = mysql.ParseDSN(c.FormatDSN())
			if err != nil || c.Params["time_zone"] != "'Asia/Shanghai'" || c.Loc.String() != statwindow.Zone {
				t.Fatalf("incorrect business time zone: %v", err)
			}
			if c.User != "synthetic" || c.Passwd != "secret" {
				t.Fatal("time zone normalization changed credentials")
			}
			if c.Timeout != 0 || c.ReadTimeout != 0 || c.WriteTimeout != 0 {
				t.Fatal("DSN parsing without defaults added connection timeouts")
			}
		})
	}
}
