package main

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"
)

func TestInstanceChecks(t *testing.T) {
	c, err := parse(`pods:
  - selector: {model: chat}
    port: 8000
    health_check:
      enabled: true
      type: http
      port: 8080
      path: /health
      interval: 5s
      timeout: 2s
      healthy_threshold: 2
      unhealthy_threshold: 3
  - name: b
    port: 8000
    health_check:
      enabled: false
external:
  - host: 10.1.1.1
    port: 9000
    health_check:
      type: tcp
      interval: 100ms
  - 10.1.1.2:8000
`, "ai")
	if err != nil {
		t.Fatal(err)
	}
	pods := map[string]pod{}
	for name, ip := range map[string]string{"a": "10.1.1.1", "b": "10.1.1.3"} {
		pods[name] = pod{name: name, ip: netip.MustParseAddr(ip), labels: map[string]string{"model": "chat"}}
	}
	all, checks := endpoints(c, pods, resolve(c, nil, nil), "")
	if len(all) != 4 || checks["10.1.1.1:8000"] != (probe{"http", "/health", 8080, 5 * time.Second, 2 * time.Second, 2, 3}) ||
		checks["10.1.1.1:9000"] != (probe{"tcp", "", 9000, 100 * time.Millisecond, 2 * time.Second, 2, 3}) ||
		checks["10.1.1.3:8000"].kind != "" || checks["10.1.1.2:8000"].kind != "" {
		t.Fatal(checks)
	}
}

func TestBadCheck(t *testing.T) {
	for _, bad := range []string{"type: http", "type: ftp", "type: tcp, path: /", "type: http, path: bad", "type: tcp, interval: 0s", "type: tcp, timeout: -1s", "type: tcp, port: 0", "type: tcp, unhealthy_threshold: 0", "type: tcp, healthy_threshold: -1", "type: tcp, timout: 1s"} {
		for _, input := range []string{"external: [{host: example.com", "pods: [{name: pod"} {
			if _, err := parse(input+", port: 80, health_check: {"+bad+"}}]", "ai"); err == nil {
				t.Error(bad)
			}
		}
	}
}

func TestThresholds(t *testing.T) {
	m := monitor{probe: probe{healthy: 2, unhealthy: 3}}
	for i, ok := range []bool{true, false, true, true, false, false, true, false, false, false, true, true} {
		changed := m.record(ok)
		if changed != (i == 3 || i == 9 || i == 11) || m.ready.Load() != (i >= 3 && i < 9 || i == 11) {
			t.Fatal(i)
		}
	}
}

func TestProbeUpdate(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(200)
		case "/redirect":
			http.Redirect(w, r, "/ok", 302)
		case "/slow":
			<-r.Context().Done()
		default:
			w.WriteHeader(503)
		}
	}))
	defer server.Close()
	addr := server.Listener.Addr().(*net.TCPAddr)
	p := probe{"http", "/ok", uint16(addr.Port), time.Second, time.Second, 1, 1}
	for _, path := range []string{"/ok", "/redirect", "/error", "/slow"} {
		test := p
		test.path = path
		if path == "/slow" {
			test.timeout = 30 * time.Millisecond
		}
		if test.check(context.Background(), "127.0.0.1") != (path == "/ok") {
			t.Error(path)
		}
	}
	h := newHealthPool()
	defer h.sync(nil)
	key := "127.0.0.1:8000"
	members := members{key: nil, "another": nil}
	checks := map[string]probe{key: p}
	h.sync(checks)
	select {
	case <-h.changed:
	case <-time.After(3 * time.Second):
		t.Fatal("probe did not start")
	}
	old := h.active[key]
	h.sync(checks)
	if old != h.active[key] || len(h.available(members)) != 2 {
		t.Fatal("unchanged probe reset")
	}
	p.path = "/error"
	checks[key] = p
	h.sync(checks)
	old.ready.Store(true)
	if h.active[key] == old || len(h.available(members)) != 1 {
		t.Fatal("stale probe result")
	}
	h.sync(nil)
	if len(h.active) != 0 || len(h.available(members)) != 2 {
		t.Fatal("disabled probe still active")
	}
	p.kind = "tcp"
	if !p.check(context.Background(), "127.0.0.1") {
		t.Fatal("tcp")
	}
}
