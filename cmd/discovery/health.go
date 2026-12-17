package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
)

// Pointers distinguish omitted fields from explicit zero values.
type healthCheck struct {
	Enabled   *bool
	Type      string
	Port      *uint16
	Path      string
	Interval  *time.Duration
	Timeout   *time.Duration
	Healthy   *int `yaml:"healthy_threshold"`
	Unhealthy *int `yaml:"unhealthy_threshold"`
}

type probe struct {
	kind, path         string
	port               uint16
	interval, timeout  time.Duration
	healthy, unhealthy int
}

func valueOr[T any](v *T, fallback T) T {
	if v == nil {
		return fallback
	}
	return *v
}

func (h *healthCheck) settings(port uint16) probe {
	if h == nil || !valueOr(h.Enabled, true) {
		return probe{}
	}
	return probe{kind: h.Type, path: h.Path, port: valueOr(h.Port, port),
		interval: valueOr(h.Interval, 5*time.Second), timeout: valueOr(h.Timeout, 2*time.Second),
		healthy: valueOr(h.Healthy, 2), unhealthy: valueOr(h.Unhealthy, 3)}
}

func (h *healthCheck) valid() bool {
	if h == nil || !valueOr(h.Enabled, true) {
		return true
	}
	p := h.settings(1)
	if p.port == 0 || p.interval <= 0 || p.timeout <= 0 || p.healthy <= 0 || p.unhealthy <= 0 {
		return false
	}
	switch p.kind {
	case "tcp":
		return p.path == ""
	case "http":
		_, err := url.ParseRequestURI(p.path)
		return err == nil && strings.HasPrefix(p.path, "/") && !strings.ContainsAny(p.path, " #")
	}
	return false
}

var healthHTTP = &http.Client{
	Transport:     &http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 16384},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (p probe) check(parent context.Context, host string) bool {
	ctx, cancel := context.WithTimeout(parent, p.timeout)
	defer cancel()
	addr := fmt.Sprintf("%s:%d", host, p.port)
	if p.kind == "tcp" {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp4", addr)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+p.path, nil)
	if err != nil {
		return false
	}
	resp, err := healthHTTP.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

type monitor struct {
	probe
	cancel context.CancelFunc
	ready  atomic.Bool
	streak int
}

// Only the probe goroutine updates streak. The publisher reads ready.
func (m *monitor) record(ok bool) bool {
	if ok == m.ready.Load() {
		m.streak = 0
		return false
	}
	m.streak++
	threshold := m.unhealthy
	if ok {
		threshold = m.healthy
	}
	if m.streak < threshold {
		return false
	}
	m.streak = 0
	m.ready.Store(ok)
	return true
}

type healthPool struct {
	active  map[string]*monitor
	changed chan struct{}
	slots   chan struct{}
}

func newHealthPool() *healthPool {
	return &healthPool{active: map[string]*monitor{}, changed: make(chan struct{}, 1), slots: make(chan struct{}, 64)}
}

func (h *healthPool) run(ctx context.Context, addr string, m *monitor) {
	host, _, _ := net.SplitHostPort(addr)
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case h.slots <- struct{}{}:
		}
		ok := m.check(ctx, host)
		<-h.slots
		if ctx.Err() != nil {
			return
		}
		if m.record(ok) {
			log.Printf("model %s healthy=%t", addr, ok)
			select {
			case h.changed <- struct{}{}:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Replacing a monitor isolates late results from the new configuration.
func (h *healthPool) sync(checks map[string]probe) {
	for addr, m := range h.active {
		if checks[addr] != m.probe {
			m.cancel()
			delete(h.active, addr)
		}
	}
	for addr, p := range checks {
		if p.kind == "" || h.active[addr] != nil {
			continue
		}
		ctx, cancel := context.WithCancel(context.Background())
		m := &monitor{probe: p, cancel: cancel}
		h.active[addr] = m
		go h.run(ctx, addr, m)
	}
}

func (h *healthPool) available(all members) members {
	ready := make(members, len(all))
	for addr, labels := range all {
		if m := h.active[addr]; m == nil || m.ready.Load() {
			ready[addr] = labels
		}
	}
	return ready
}
