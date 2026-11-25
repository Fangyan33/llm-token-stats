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
				http.Redirect(w, r, backend.URL+r.URL.RequestURI(), status)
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

func TestRedirectRejectsUnsafeTargets(t *testing.T) {
	s := testStore(t, "https://fe.test:8030", "password")
	initial, _ := http.NewRequest(http.MethodPut, "http://fe.test:8030/api/load", nil)
	secure, _ := http.NewRequest(http.MethodPut, "https://be.test:8040/api/load", nil)
	for _, target := range []string{
		"http://be.test:8040/api/load", "ftp://be.test:8040/api/load",
		"https://user:password@be.test:8040/api/load", "https:///api/load",
	} {
		r, _ := http.NewRequest(http.MethodPut, target, nil)
		// Also reject HTTP -> HTTPS -> HTTP downgrades.
		if err := s.HTTP.CheckRedirect(r, []*http.Request{initial, secure}); err == nil {
			t.Fatal("unsafe redirect accepted")
		}
	}
	r, _ := http.NewRequest(http.MethodGet, "https://be.test:8040/api/load", nil)
	if err := s.HTTP.CheckRedirect(r, []*http.Request{secure}); err == nil {
		t.Fatal("non-PUT redirect accepted")
	}
	r.Method = http.MethodPut
	if err := s.HTTP.CheckRedirect(r, []*http.Request{initial, initial, initial, initial}); err == nil {
		t.Fatal("redirect limit ignored")
	}
	if err := s.HTTP.CheckRedirect(r, []*http.Request{initial}); err != nil {
		t.Fatal("HTTP to HTTPS upgrade rejected", err)
	}
	if err := s.HTTP.CheckRedirect(r, []*http.Request{secure}); err != nil {
		t.Fatal("cross-origin HTTPS redirect rejected", err)
	}
}

func TestRedirectRejectedBeforeSendingToTarget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		tls    bool
	}{
		{"embedded_credentials", http.StatusTemporaryRedirect, false},
		{"unsupported_scheme", http.StatusTemporaryRedirect, false},
		{"https_downgrade", http.StatusTemporaryRedirect, true},
		{"method_301", http.StatusMovedPermanently, false},
		{"method_302", http.StatusFound, false},
		{"method_303", http.StatusSeeOther, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
			}))
			defer backend.Close()
			target := backend.URL + "/api/load"
			if tc.name == "embedded_credentials" {
				target = strings.Replace(target, "http://", "http://user:password@", 1)
			}
			if tc.name == "unsupported_scheme" {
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
			s := testStore(t, frontend.URL, "password")
			s.HTTP.Transport = frontend.Client().Transport
			r, _ := http.NewRequest(http.MethodPut, frontend.URL, strings.NewReader("{}\n"))
			r.SetBasicAuth(s.username, s.password)
			res, err := s.HTTP.Do(r)
			if res != nil {
				res.Body.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "doris_redirect") {
				t.Fatalf("expected redirect rejection, got %v", err)
			}
			if calls.Load() != 0 {
				t.Fatal("rejected target received a request")
			}
		})
	}
}

func TestRedirectLimit(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		http.Redirect(w, r, "/hop/"+strconv.Itoa(int(n)), http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	s := testStore(t, server.URL, "password")
	r, _ := http.NewRequest(http.MethodPut, server.URL, strings.NewReader("{}\n"))
	res, err := s.HTTP.Do(r)
	if res != nil {
		res.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "doris_redirect") || calls.Load() != 4 {
		t.Fatalf("expected initial request plus three redirects, calls=%d, error=%v", calls.Load(), err)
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
