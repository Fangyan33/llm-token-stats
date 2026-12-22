package main

import (
	"strconv"
	"strings"
	"time"

	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm"
)

type sample struct {
	last  time.Time
	count int
}

type stats struct {
	prefix      string
	counters    map[string]proxywasm.MetricCounter
	logs        map[string]*sample
	failed      bool
	gauge       proxywasm.MetricGauge
	latency     proxywasm.MetricHistogram
	concurrency proxywasm.MetricHistogram
}

func (r *root) initStats() {
	defer func() { _ = recover() }()
	r.prefix = "auth." + strings.ReplaceAll(r.vm.service, "/", ".") + "." + strconv.Itoa(r.vm.port) + "."
	if r.cfg.Istio {
		r.prefix = "auth.istio."
	}
	r.logs = map[string]*sample{}
	r.counters = map[string]proxywasm.MetricCounter{}
	r.gauge = proxywasm.DefineGaugeMetric(r.prefix + "waiting")
	r.latency = proxywasm.DefineHistogramMetric(r.prefix + "latency_ms")
	r.concurrency = proxywasm.DefineHistogramMetric(r.prefix + "concurrency")
}

func (r *root) waiting(delta int64) {
	defer func() { _ = recover() }()
	r.gauge.Add(delta)
	if delta > 0 {
		if count := r.gauge.Value(); count > 0 {
			r.concurrency.Record(uint64(count))
		}
	}
}

func (s *stream) record(outcome string) {
	defer func() { _ = recover() }()
	r := s.r
	now := time.Now()
	_, denied := denials[outcome]
	if outcome != "closed" && r.cfg.Level != "error" {
		failed := !denied && outcome != "authorized" && outcome != "bypass"
		if !failed && r.failed {
			proxywasm.LogWarn("auth service recovered")
		}
		r.failed = failed
		if failed || denied {
			p := r.logs[outcome]
			if p == nil {
				p = &sample{}
				r.logs[outcome] = p
			}
			p.count++
			if now.Sub(p.last) >= time.Minute {
				proxywasm.LogWarnf("auth result=%s count=%d", outcome, p.count)
				p.last = now
				p.count = 0
			}
		}
	}
	for _, name := range []string{"requests", outcome} {
		m, ok := r.counters[name]
		if !ok {
			m = proxywasm.DefineCounterMetric(r.prefix + name)
			r.counters[name] = m
		}
		m.Increment(1)
	}
	r.latency.Record(uint64(now.Sub(s.started) / time.Millisecond))
}
