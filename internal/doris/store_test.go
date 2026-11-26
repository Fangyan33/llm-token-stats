package doris

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/go-sql-driver/mysql"
)

// An absent transaction lets Load reach the HTTP path without a live database.
type absentTransaction struct{}

func (absentTransaction) Connect(context.Context) (driver.Conn, error) {
	return absentTransaction{}, nil
}
func (absentTransaction) Driver() driver.Driver { return nil }
func (absentTransaction) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected_prepare")
}
func (absentTransaction) Close() error              { return nil }
func (absentTransaction) Begin() (driver.Tx, error) { return nil, errors.New("unexpected_begin") }
func (absentTransaction) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if !strings.HasPrefix(query, "SHOW TRANSACTION FROM ") {
		return nil, errors.New("unexpected_query")
	}
	return absentTransaction{}, nil
}
func (absentTransaction) Columns() []string         { return []string{"TransactionStatus"} }
func (absentTransaction) Next([]driver.Value) error { return io.EOF }

type failedTransaction struct {
	absentTransaction
	err error
}

func (f failedTransaction) Connect(context.Context) (driver.Conn, error) { return f, nil }
func (f failedTransaction) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return nil, f.err
}

func TestTransactionAbsenceDoesNotLogAnOutage(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		code          uint16
		absent        bool
	}{
		{"missing", "errCode = 2, detailMessage = transaction with label synthetic_label does not exist", 1105, true},
		{"missing_without_prefix", "transaction with label synthetic_label does not exist", 1105, true},
		{"other_label", "transaction with label another_label does not exist", 1105, false},
		{"real_sql_failure", "unavailable backend", 1105, false},
		{"auth_failure", "synthetic-secret-password", 1045, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			l := logging.New("consumer", &out, slog.LevelInfo)
			defer l.Close()
			restore := logging.SetDefault(l)
			defer restore()
			db := sql.OpenDB(failedTransaction{err: &mysql.MySQLError{Number: tc.code, Message: tc.message}})
			defer db.Close()
			s := &Store{DB: db, Cfg: config.Doris{Database: "metering"}}
			visible, err := s.visible(t.Context(), "synthetic_label")
			if visible || (err == nil) != tc.absent {
				t.Fatal("incorrect transaction classification", visible, err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if !l.Flush(ctx) {
				t.Fatal("flush timeout")
			}
			if strings.Contains(out.String(), "event=doris_sql_failed") == tc.absent || strings.Contains(out.String(), "synthetic-secret-password") {
				t.Fatal("normal absence was logged or SQL outage was hidden", out.String())
			}
		})
	}
}

func testStore(t *testing.T, target string, password string) *Store {
	t.Helper()
	t.Setenv("DORIS_USER", "obsolete-user")
	t.Setenv("DORIS_PASSWORD", "obsolete-password")
	t.Setenv("TEST_DORIS_DSN", "synthetic-user:"+password+"@tcp(127.0.0.1:9030)/metering")
	s, err := New(config.Doris{Database: "metering", DSNEnv: "TEST_DORIS_DSN", FE: target})
	if err != nil {
		t.Fatal(err)
	}
	s.DB.Close()
	s.DB = sql.OpenDB(absentTransaction{})
	t.Cleanup(func() { s.DB.Close(); s.HTTP.CloseIdleConnections() })
	// SQL and HTTP must retain the initialization-time snapshot together.
	t.Setenv("TEST_DORIS_DSN", "changed:changed@tcp(127.0.0.1:9030)/metering")
	return s
}

func TestLoadUsesDSNCredentials(t *testing.T) {
	for _, password := range []string{"synthetic-password", "", "special:@/?#%+中文"} {
		t.Run(password, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("timezone") != "Asia/Shanghai" {
					t.Error("Stream Load did not use the Beijing business time zone")
				}
				if r.Header.Get("timeout") != "30" {
					t.Error("Stream Load did not use the 30-second server timeout")
				}
				user, pass, ok := r.BasicAuth()
				if !ok || user != "synthetic-user" || pass != password {
					t.Error("HTTP credentials differ from DSN")
				}
				io.Copy(io.Discard, r.Body)
				io.WriteString(w, `{"Status":"Fail"}`)
			}))
			defer server.Close()
			s := testStore(t, server.URL, password)
			if s.HTTP.Timeout != 60*time.Second {
				t.Fatal("HTTP timeout must allow the 30-second load plus transport overhead")
			}
			if err := s.Load(t.Context(), "consumer_partition_origins", "test", []byte("{}\n"), nil); err == nil || err.Error() != "doris_load" {
				t.Fatalf("expected deliberate HTTP rejection, got %v", err)
			}
			if calls.Load() != 1 {
				t.Fatal("Stream Load was not sent exactly once")
			}
		})
	}
}

func TestLoadCrossOriginRedirectReplaysBatch(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			const password = "redirect-password"
			body := strings.Repeat("{}\n", 4096)
			var calls atomic.Int32
			check := func(r *http.Request) {
				calls.Add(1)
				user, pass, ok := r.BasicAuth()
				if !ok || user != "synthetic-user" || pass != password {
					t.Error("request lost DSN credentials")
				}
				if r.Method != http.MethodPut {
					t.Error("redirect changed method")
				}
				for key, want := range map[string]string{
					"label": "redirect_test", "Expect": "100-continue", "format": "json",
					"read_json_by_line": "true", "max_filter_ratio": "0",
					"timezone": "Asia/Shanghai", "strict_mode": "true", "timeout": "30",
				} {
					if r.Header.Get(key) != want {
						t.Errorf("request lost header %s", key)
					}
				}
				got, err := io.ReadAll(r.Body)
				if err != nil || string(got) != body {
					t.Error("redirect lost batch body")
				}
			}
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				check(r)
				io.WriteString(w, `{"Status":"Fail"}`)
			}))
			defer backend.Close()
			middle := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				check(r)
				target := strings.Replace(backend.URL, "http://", "http://upstream-user:upstream-password@", 1)
				http.Redirect(w, r, target+r.URL.RequestURI(), status)
			}))
			defer middle.Close()
			// Cross hostname boundaries on both hops so net/http strips Authorization.
			destination := strings.Replace(middle.URL, "127.0.0.1", "localhost", 1)
			frontend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				check(r)
				http.Redirect(w, r, destination+r.URL.RequestURI(), status)
			}))
			defer frontend.Close()
			s := testStore(t, frontend.URL, password)
			if err := s.Load(t.Context(), "consumer_partition_origins", "redirect_test", []byte(body), nil); err == nil || err.Error() != "doris_load" {
				t.Fatalf("expected deliberate HTTP rejection, got %v", err)
			}
			if calls.Load() != 3 {
				t.Fatal("expected requests to frontend, middle and backend")
			}
		})
	}
}

func TestRedirectPolicyOnlyWarns(t *testing.T) {
	s := testStore(t, "https://fe.test:8030", "dsn-password")
	initial, _ := http.NewRequest(http.MethodPut, "http://fe.test:8030/api/load", nil)
	secure, _ := http.NewRequest(http.MethodPut, "https://be.test:8040/api/load", nil)
	for _, tc := range []struct {
		name, target, method string
		via                  []*http.Request
	}{
		{"unsupported_scheme", "ftp://be.test:8040/api/load", http.MethodPut, []*http.Request{initial}},
		{"missing_hostname", "https:///api/load", http.MethodPut, []*http.Request{initial}},
		{"embedded_credentials", "https://upstream-user:upstream-password@be.test:8040/api/load", http.MethodPut, []*http.Request{initial}},
		{"method_changed", "https://be.test:8040/api/load", http.MethodGet, []*http.Request{secure}},
		{"https_downgrade", "http://be.test:8040/api/load", http.MethodPut, []*http.Request{initial, secure}},
		{"redirect_limit_exceeded", "https://be.test:8040/api/load", http.MethodPut, []*http.Request{initial, initial, initial, initial}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			l := logging.New("consumer", &out, slog.LevelInfo)
			defer l.Close()
			restore := logging.SetDefault(l)
			defer restore()
			r, err := http.NewRequest(tc.method, tc.target, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.HTTP.CheckRedirect(r, tc.via); err != nil {
				t.Fatal("redirect policy blocked the request", err)
			}
			user, password, ok := r.BasicAuth()
			if !ok || user != "synthetic-user" || password != "dsn-password" || r.URL.User != nil {
				t.Fatal("redirect must use the DSN credential snapshot")
			}
			l.Close()
			if !strings.Contains(out.String(), "reason="+tc.name) || !strings.Contains(out.String(), "event=doris_redirect_warning") || !strings.Contains(out.String(), "level=WARN") {
				t.Fatal("missing redirect warning", out.String())
			}
		})
	}
}

func TestRedirectWarningsFollowTarget(t *testing.T) {
	for _, tc := range []struct {
		name, userinfo, reason string
		status                 int
		tls                    bool
	}{
		{"username", "upstream-user@", "embedded_credentials", http.StatusTemporaryRedirect, false},
		{"username_password", "upstream-user:upstream-password@", "embedded_credentials", http.StatusTemporaryRedirect, false},
		{"empty_userinfo", "@", "embedded_credentials", http.StatusTemporaryRedirect, false},
		{"unsupported_scheme", "", "unsupported_scheme", http.StatusTemporaryRedirect, false},
		{"https_downgrade", "", "https_downgrade", http.StatusTemporaryRedirect, true},
		{"method_301", "", "method_changed", http.StatusMovedPermanently, false},
		{"method_302", "", "method_changed", http.StatusFound, false},
		{"method_303", "", "method_changed", http.StatusSeeOther, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			l := logging.New("consumer", &out, slog.LevelInfo)
			defer l.Close()
			restore := logging.SetDefault(l)
			defer restore()
			body := strings.Repeat("{}\n", 4096)
			method, wantBody := http.MethodPut, body
			if tc.reason == "method_changed" {
				method, wantBody = http.MethodGet, ""
			}
			var calls atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				user, password, ok := r.BasicAuth()
				if !ok || user != "synthetic-user" || password != "dsn-password" {
					t.Error("redirect lost DSN credentials")
				}
				got, err := io.ReadAll(r.Body)
				if err != nil || string(got) != wantBody || r.Method != method || r.Header.Get("label") != "redirect_test" {
					t.Error("unexpected redirected method, body or label")
				}
				if r.URL.Path != "/private-path" || r.URL.RawQuery != "token=private-query" {
					t.Error("redirect changed target path or query")
				}
				io.WriteString(w, "ok")
			}))
			defer backend.Close()
			target := strings.Replace(backend.URL, "http://", "http://"+tc.userinfo, 1) + "/private-path?token=private-query#private-fragment"
			if tc.reason == "unsupported_scheme" {
				target = strings.Replace(target, "http://", "ftp://", 1)
			}
			frontend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target, tc.status)
			}))
			if tc.tls {
				frontend.StartTLS()
			} else {
				frontend.Start()
			}
			defer frontend.Close()
			s := testStore(t, frontend.URL, "dsn-password")
			s.HTTP.Transport = frontend.Client().Transport
			r, _ := http.NewRequest(http.MethodPut, frontend.URL, strings.NewReader(body))
			r.SetBasicAuth(s.username, s.password)
			r.Header.Set("label", "redirect_test")
			res, err := s.HTTP.Do(r)
			if res != nil {
				res.Body.Close()
			}
			if tc.reason == "unsupported_scheme" {
				if err == nil || strings.Contains(err.Error(), "doris_redirect") || calls.Load() != 0 {
					t.Fatal("expected HTTP transport failure after allowing redirect")
				}
				logging.Failure("doris_stream_load_failed", "doris_http", err)
			} else if err != nil || res.StatusCode != http.StatusOK || calls.Load() != 1 {
				t.Fatalf("expected request to reach redirect target, calls=%d, error=%v", calls.Load(), err)
			}
			l.Close()
			logs := out.String()
			fromScheme, toScheme := "http", "http"
			if tc.tls {
				fromScheme = "https"
			}
			if tc.reason == "unsupported_scheme" {
				toScheme = "ftp"
			}
			for _, want := range []string{"level=WARN", "event=doris_redirect_warning", "reason=" + tc.reason,
				"redirect_hop=1", "http_status=" + strconv.Itoa(tc.status), "from_host=" + frontend.Listener.Addr().String(),
				"to_host=" + backend.Listener.Addr().String(), "redirect_method=" + method,
				"from_scheme=" + fromScheme, "to_scheme=" + toScheme} {
				if !strings.Contains(logs, want) {
					t.Fatalf("missing %q in %s", want, logs)
				}
			}
			for _, secret := range []string{"upstream-user", "upstream-password", "dsn-password", "private-path", "private-query", "private-fragment"} {
				if strings.Contains(logs, secret) {
					t.Fatalf("sensitive URL component in %s", logs)
				}
			}
		})
	}
}

func TestRedirectBeyondThreeHops(t *testing.T) {
	var out bytes.Buffer
	l := logging.New("consumer", &out, slog.LevelInfo)
	defer l.Close()
	restore := logging.SetDefault(l)
	defer restore()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		body, err := io.ReadAll(r.Body)
		user, password, ok := r.BasicAuth()
		if err != nil || string(body) != "{}\n" || r.Method != http.MethodPut || !ok || user != "synthetic-user" || password != "password" {
			t.Error("redirect lost method, body or credentials")
		}
		if n <= 12 {
			http.Redirect(w, r, "/hop/"+strconv.Itoa(int(n)), http.StatusTemporaryRedirect)
			return
		}
		io.WriteString(w, "ok")
	}))
	defer server.Close()
	s := testStore(t, server.URL, "password")
	r, _ := http.NewRequest(http.MethodPut, server.URL, strings.NewReader("{}\n"))
	r.SetBasicAuth(s.username, s.password)
	res, err := s.HTTP.Do(r)
	if err != nil {
		t.Fatal("redirect chain failed", err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK || calls.Load() != 13 {
		t.Fatalf("expected twelve redirects followed by success, calls=%d", calls.Load())
	}
	l.Close()
	logs := out.String()
	for _, want := range []string{"reason=redirect_limit_exceeded", "event=doris_redirect_warning", "redirect_hop=4",
		"event=doris_redirect_warning_summary", "suppressed_count=8"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("missing %q in %s", want, logs)
		}
	}
}

func TestRedirectLoopStopsAtDeadline(t *testing.T) {
	for _, timeout := range []string{"http_timeout", "context_deadline"} {
		t.Run(timeout, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				http.Redirect(w, r, "/hop/"+strconv.Itoa(int(n)), http.StatusTemporaryRedirect)
			}))
			defer server.Close()
			s := testStore(t, server.URL, "password")
			ctx := t.Context()
			if timeout == "http_timeout" {
				s.HTTP.Timeout = 200 * time.Millisecond
			} else {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
			}
			r, _ := http.NewRequestWithContext(ctx, http.MethodPut, server.URL, strings.NewReader("{}\n"))
			res, err := s.HTTP.Do(r)
			if res != nil {
				res.Body.Close()
			}
			if !errors.Is(err, context.DeadlineExceeded) || calls.Load() <= 4 {
				t.Fatalf("expected deadline after following more than three redirects, calls=%d, error=%v", calls.Load(), err)
			}
		})
	}
}

func TestNewRejectsInvalidLoadURL(t *testing.T) {
	t.Setenv("TEST_DORIS_DSN", "synthetic-user:password@tcp(127.0.0.1:9030)/metering")
	for _, target := range []string{
		"", "relative/path", "ftp://fe.test:8030", "http:///api/load", "http://:8030",
		"http://private-user:private-password@fe.test:8030", "http://fe.test:badport",
	} {
		_, err := New(config.Doris{Database: "metering", DSNEnv: "TEST_DORIS_DSN", FE: target})
		if err == nil || err.Error() != "doris_target" || strings.Contains(fmt.Sprintf("%+v", err), "private-password") {
			t.Fatalf("expected credential-free target validation error, got %v", err)
		}
	}
}

func TestNewRejectsInvalidDSNWithoutCredentialsInErrors(t *testing.T) {
	for _, dsn := range []string{"", "private-user:private-password@tcp(bad/metering", "private-user:private-password@tcp(localhost:9030)/other"} {
		t.Setenv("TEST_DORIS_DSN", dsn)
		_, err := New(config.Doris{Database: "metering", DSNEnv: "TEST_DORIS_DSN"})
		if err == nil || err.Error() != "doris_dsn" {
			t.Fatalf("expected fixed DSN error, got %v", err)
		}
	}
}
