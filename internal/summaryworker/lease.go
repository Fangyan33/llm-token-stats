package summaryworker

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Lease ownership is checked before mutations. Expiry alone never authorizes
// takeover: the old Pod must be gone/terminated and Doris jobs must be idle.
type kubeGuard struct {
	mu                           sync.Mutex
	client                       *http.Client
	base, path, namespace, owner string
	last                         time.Time
	lost                         bool
	stop                         chan struct{}
	done                         chan struct{}
	store                        *Store
}
type lease struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	Spec struct {
		Holder      string `json:"holderIdentity"`
		Duration    int    `json:"leaseDurationSeconds"`
		Renew       string `json:"renewTime"`
		Acquire     string `json:"acquireTime"`
		Transitions int    `json:"leaseTransitions"`
	} `json:"spec"`
}

func formatLeaseTime(t time.Time) string {
	// The Kubernetes MicroTime JSON format requires exactly six fractional digits.
	return t.UTC().Format("2006-01-02T15:04:05.000000Z07:00")
}

func KubernetesGuard(ctx context.Context, name string, store *Store) (Guard, error) {
	ns, pod, uid := os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME"), os.Getenv("POD_UID")
	r := &configdiag.Report{Source: "environment"}
	for _, pair := range [][2]string{{"POD_NAMESPACE", ns}, {"POD_NAME", pod}, {"POD_UID", uid}} {
		if pair[1] == "" {
			r.Merge(configdiag.Environment("pod_identity_required", pair[0], pair[0], "environment_variable_empty", "Kubernetes Pod identity"))
		}
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	ca, e := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
	if e != nil {
		return nil, logging.WithFields("kubernetes_ca", e, "phase", "read_serviceaccount_ca", "reason", "file_read_failed")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, logging.WithFields("kubernetes_ca", nil, "phase", "parse_serviceaccount_ca", "reason", "invalid_ca_pem")
	}
	g := &kubeGuard{client: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}}}, base: "https://kubernetes.default.svc", path: "/apis/coordination.k8s.io/v1/namespaces/" + ns + "/leases/" + name, namespace: ns, owner: pod + "/" + uid + "/" + newID(), stop: make(chan struct{}), done: make(chan struct{}), store: store}
	var l lease
	if _, e = g.api(ctx, "GET", g.path, nil, &l); e != nil {
		return nil, e
	}
	if l.Spec.Holder != "" && l.Spec.Holder != g.owner {
		renew, e := time.Parse(time.RFC3339Nano, l.Spec.Renew)
		if e != nil || l.Spec.Duration <= 0 || time.Now().Before(renew.Add(time.Duration(l.Spec.Duration)*time.Second)) {
			return nil, logging.WithCause("summary_already_running", nil)
		}
		old := strings.Split(l.Spec.Holder, "/")
		if len(old) != 3 {
			return nil, logging.WithCause("lease_owner_unverifiable", nil)
		}
		var p struct {
			Metadata struct {
				UID string `json:"uid"`
			} `json:"metadata"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		}
		code, e := g.api(ctx, "GET", "/api/v1/namespaces/"+ns+"/pods/"+old[0], nil, &p)
		if code != http.StatusNotFound && (e != nil || p.Metadata.UID == old[1] && (p.Status.Phase != "Succeeded" && p.Status.Phase != "Failed")) {
			return nil, logging.WithCause("old_pod_not_terminated", nil)
		}
		if e = g.idle(ctx); e != nil {
			return nil, e
		}
		frontends, e := store.rows(ctx, "SHOW FRONTENDS")
		if e != nil {
			return nil, e
		}
		if len(frontends) != 1 {
			return nil, logging.WithCause("multi_fe_takeover_requires_verification", nil)
		}
		processes, e := store.rows(ctx, "SHOW PROCESSLIST")
		if e != nil {
			return nil, e
		}
		if e = sqlIdle(processes, store.Database); e != nil {
			return nil, e
		}
	}
	l.Spec.Holder = g.owner
	l.Spec.Duration = 90
	l.Spec.Renew = formatLeaseTime(time.Now())
	l.Spec.Acquire = l.Spec.Renew
	l.Spec.Transitions++
	if _, e = g.api(ctx, "PUT", g.path, l, nil); e != nil {
		return nil, e
	}
	g.last = time.Now()
	go func() {
		defer close(g.done)
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-g.stop:
				return
			case <-ctx.Done():
				g.mu.Lock()
				g.lost = true
				g.mu.Unlock()
				return
			case <-ticker.C:
				g.mu.Lock()
				var next lease
				_, e := g.api(ctx, "GET", g.path, nil, &next)
				if e == nil && next.Spec.Holder == g.owner {
					next.Spec.Renew = formatLeaseTime(time.Now())
					_, e = g.api(ctx, "PUT", g.path, next, nil)
				} else {
					e = logging.WithCause("lease_lost", nil)
				}
				if e != nil {
					g.lost = true
					g.mu.Unlock()
					logging.Error("summary_lease_lost", e, "lease", name)
					return
				}
				g.last = time.Now()
				g.mu.Unlock()
				logging.Debug("summary_lease_renewed", "lease", name)
			}
		}
	}()
	return g, nil
}
func (g *kubeGuard) api(ctx context.Context, method, path string, in, out any) (int, error) {
	var b []byte
	if in != nil {
		var e error
		b, e = json.Marshal(in)
		if e != nil {
			return 0, e
		}
	}
	token, e := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token")
	if e != nil {
		return 0, logging.WithFields("kubernetes_token", e, "phase", "read_serviceaccount_token", "reason", "file_read_failed")
	}
	req, e := http.NewRequestWithContext(ctx, method, g.base+path, bytes.NewReader(b))
	if e != nil {
		return 0, e
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Content-Type", "application/json")
	res, e := g.client.Do(req)
	if e != nil {
		logging.Failure("kubernetes_request_failed", "kubernetes_api/"+kubernetesResource(path), e, "method", method, "resource_kind", kubernetesResource(path))
		return 0, logging.WithCause("kubernetes_request", e)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		if res.StatusCode != http.StatusNotFound {
			logging.Failure("kubernetes_response_failed", "kubernetes_api/"+kubernetesResource(path), nil, "method", method, "resource_kind", kubernetesResource(path), "http_status", res.StatusCode)
		}
		return res.StatusCode, logging.WithFields("kubernetes_status_"+strconv.Itoa(res.StatusCode), nil, "method", method, "resource_kind", kubernetesResource(path), "http_status", res.StatusCode)
	}
	if out != nil {
		if e = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(out); e != nil {
			logging.Failure("kubernetes_response_failed", "kubernetes_api/"+kubernetesResource(path), e, "resource_kind", kubernetesResource(path), "phase", "decode", "http_status", res.StatusCode)
			return res.StatusCode, logging.WithCause("kubernetes_response", e)
		}
	}
	logging.Recovered("kubernetes_api/"+kubernetesResource(path), "kubernetes_api_recovered")
	return res.StatusCode, nil
}
func (g *kubeGuard) Check(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.lost || time.Since(g.last) > 45*time.Second {
		logging.Failure("summary_lease_unavailable", "summary_lease", nil, "last_renewal_age_ms", time.Since(g.last).Milliseconds())
		return logging.WithCause("summary_lease_lost", nil)
	}
	return nil
}
func (g *kubeGuard) idle(ctx context.Context) error {
	for _, v := range []string{"usage_daily_mv", "usage_monthly_mv"} {
		rows, e := g.store.tasks(ctx, v)
		if e != nil {
			return e
		}
		for _, r := range rows {
			if r["Status"] == "RUNNING" || r["Status"] == "PENDING" {
				return logging.WithCause("old_refresh_not_finished", nil)
			}
		}
	}
	return nil
}
func (g *kubeGuard) Close() error {
	close(g.stop)
	<-g.done
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.lost {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if e := g.idle(ctx); e != nil {
		return e
	}
	var l lease
	if _, e := g.api(ctx, "GET", g.path, nil, &l); e != nil {
		return e
	}
	if l.Spec.Holder != g.owner {
		return logging.WithCause("summary_lease_lost", nil)
	}
	l.Spec.Holder = ""
	_, e := g.api(ctx, "PUT", g.path, l, nil)
	return e
}

// A dead Pod can leave a server-side INSERT running after its TCP connection
// closes. Do not take over while any statement in this database is still active.
func sqlIdle(rows []map[string]string, database string) error {
	for _, r := range rows {
		if _, ok := r["Command"]; !ok {
			return logging.WithCause("process_list_unverifiable", nil)
		}
		if r["CurrentConnected"] == "Yes" || r["Db"] != database {
			continue
		}
		if !strings.EqualFold(r["Command"], "Sleep") {
			return logging.WithCause("old_sql_not_finished", nil)
		}
	}
	return nil
}

func kubernetesResource(path string) string {
	if strings.HasPrefix(path, "/apis/coordination.k8s.io/") {
		return "lease"
	}
	if strings.Contains(path, "/pods/") {
		return "pod"
	}
	return "unknown"
}
