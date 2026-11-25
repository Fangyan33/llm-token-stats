package config

import (
	"os"
	"strings"

	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
	"github.com/go-sql-driver/mysql"
)

// ParseDSN snapshots credentials once. Driver messages may contain the DSN, so
// expose only a fixed reason and the name of the environment variable.
// Default parameters precede the supplied parameters so explicit values,
// including zero timeouts, take precedence using the driver's own parser.
func (c Doris) ParseDSN(code string, defaultParams ...string) (*mysql.Config, error) {
	raw := os.Getenv(c.DSNEnv)
	if raw == "" {
		return nil, configdiag.Environment(code, "doris.dsn_env", c.DSNEnv, "environment_variable_empty", "nonempty Doris DSN")
	}
	if slash := strings.LastIndex(raw, "/"); len(defaultParams) > 0 && slash >= 0 {
		database, params, _ := strings.Cut(raw[slash+1:], "?")
		raw = raw[:slash+1] + database + "?" + strings.Join(defaultParams, "&") + "&" + params
	}
	parsed, err := mysql.ParseDSN(raw)
	if err != nil {
		return nil, configdiag.Environment(code, "doris.dsn_env", c.DSNEnv, "invalid_dsn", "valid MySQL DSN")
	}
	if parsed.DBName != c.Database {
		r := configdiag.Environment(code, "doris.dsn_env", c.DSNEnv, "database_mismatch", "DSN database equals doris.database")
		r.Issues[0].RelatedField = "doris.database"
		return nil, r
	}
	// SQL and Stream Load must use the same fixed business calendar, regardless
	// of the server default or a caller's DSN session settings.
	if parsed.Params == nil {
		parsed.Params = map[string]string{}
	}
	parsed.Params["time_zone"] = "'" + statwindow.Zone + "'"
	parsed.Loc = statwindow.Location()
	return parsed, nil
}
