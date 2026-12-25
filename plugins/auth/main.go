package main

import (
	"encoding/json"
	"time"

	"github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"
	"github.com/Fangyan33/llm-token-stats/pkg/wasmrejection"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func main() { proxywasm.SetVMContext(&vm{}) }

type vm struct {
	types.DefaultVMContext
	pool     upstreamservice.Pool
	upstream string
	service  string
	port     int // Only used in local metrics.
}

func (v *vm) OnVMStart(size int) types.OnVMStartStatus {
	var cluster string
	v.pool, cluster = upstreamservice.ReadPool(size, proxywasm.GetVMConfiguration)
	v.upstream = cluster
	v.service, v.port, _ = upstreamservice.ParseUpstreamCluster(cluster, "cluster.local")
	return types.OnVMStartStatusOK
}

func (v *vm) NewPluginContext(id uint32) types.PluginContext {
	return &root{id: id, vm: v, pending: map[uint32]*stream{}}
}

type root struct {
	types.DefaultPluginContext
	reporter wasmrejection.Reporter
	id       uint32
	vm       *vm
	cfg      config
	pending  map[uint32]*stream
	stats
}

func (r *root) OnPluginStart(int) (status types.OnPluginStartStatus) {
	status = types.OnPluginStartStatusOK
	r.cfg = config{}
	defer func() {
		if recover() != nil {
			r.cfg = config{}
			proxywasm.LogError("auth initialization failed, bypassing")
		}
	}()
	raw, err := proxywasm.GetPluginConfiguration()
	c, ok := parseConfig(raw)
	if err != nil || !ok || (!c.Istio && r.vm.service == "") {
		proxywasm.LogError("invalid auth or pool configuration, bypassing")
		return
	}
	if !c.Enabled {
		return
	}
	if proxywasm.SetTickPeriodMilliSeconds(10) != nil {
		proxywasm.LogError("auth timer unavailable, bypassing")
		return
	}
	r.reporter.Root, r.reporter.Cluster = r.id, string(c.RejectionCluster)
	r.reporter.Pool, r.reporter.Upstream = r.vm.pool, r.vm.upstream
	r.cfg = c
	r.initStats()
	return
}

func (r *root) NewHttpContext(id uint32) types.HttpContext { return &stream{id: id, r: r} }

type stream struct {
	types.DefaultHttpContext
	id                uint32
	r                 *root
	started, deadline time.Time
	hash              string
	resuming          bool
}

func (s *stream) OnHttpRequestHeaders(int, bool) (action types.Action) {
	action = types.ActionContinue
	r := s.r
	c := r.cfg
	if !c.Enabled {
		return
	}
	defer func() {
		if recover() != nil {
			s.finish("panic")
			action = types.ActionContinue
		}
	}()
	s.started = time.Now()
	s.deadline = s.started.Add(time.Duration(c.Timeout) * time.Millisecond)
	headers, err := proxywasm.GetHttpRequestHeaders()
	if err != nil {
		s.finish("headers")
		return
	}
	service := r.vm.service
	if c.Istio {
		cluster, err := proxywasm.GetProperty([]string{"cluster_name"})
		var valid bool
		service, _, valid = upstreamservice.ParseUpstreamCluster(string(cluster), "cluster.local")
		if err != nil || !valid {
			s.finish("unknown_cluster")
			return
		}
	}
	req, ok := buildRequest(service, c, headers)
	if !ok {
		s.finish("headers")
		return
	}
	data, err := json.Marshal(req)
	if err != nil {
		s.finish("encode")
		return
	}
	s.hash = req.Hash
	_, err = proxywasm.DispatchHttpCall(c.Cluster, [][2]string{
		{":method", "POST"}, {":path", "/authorize"}, {":authority", c.Authority}, {"content-type", "application/json"},
	}, data, nil, c.Timeout, s.response)
	if err != nil {
		s.finish("dispatch")
		return
	}
	r.pending[s.id] = s
	r.waiting(1)
	return types.ActionPause
}

func (s *stream) finish(outcome string) {
	if s.r.pending[s.id] == s {
		delete(s.r.pending, s.id)
		s.r.waiting(-1)
	}
	s.record(outcome)
}

func (s *stream) OnHttpStreamDone() {
	if s.r.pending[s.id] == s {
		s.finish("closed")
	}
}

func readDecision(size int) (decision, bool) {
	if size <= 0 || size > 65536 {
		return decision{}, false
	}
	headers, err := proxywasm.GetHttpCallResponseHeaders()
	if err != nil {
		return decision{}, false
	}
	status := ""
	for _, p := range headers {
		if p[0] == ":status" {
			if status != "" {
				return decision{}, false
			}
			status = p[1]
		}
	}
	if status != "200" {
		return decision{}, false
	}
	data, err := proxywasm.GetHttpCallResponseBody(0, size)
	if err != nil || len(data) != size {
		return decision{}, false
	}
	return parseDecision(data)
}

func (s *stream) response(_ int, size int, _ int) {
	if s.r.pending[s.id] != s || s.resuming {
		return
	}
	defer func() {
		if recover() != nil && s.r.pending[s.id] == s {
			s.resume("panic")
		}
	}()
	d, ok := readDecision(size)
	if !time.Now().Before(s.deadline) {
		s.resume("timeout")
		return
	}
	if !ok {
		s.resume("bad_response")
		return
	}
	if d.allowed {
		if d.reason != "authorized" {
			s.resume("bypass")
			return
		}
		if s.r.cfg.PriorityQueueEnabled && s.hash != "" {
			if err := s.inject(d.tier); err != nil {
				s.resume("injection")
				return
			}
		}
		if d.customerID != "" && d.customerName != "" && s.hash != "" {
			// Stream-scoped metadata never reaches HTTP headers.
			raw, err := json.Marshal([3]string{s.hash, d.customerID, d.customerName})
			if err == nil {
				_ = proxywasm.SetProperty([]string{"llm_token_stats_auth"}, raw)
			}
		}
		s.resume("authorized")
		return
	}
	deny := denials[d.reason]
	if proxywasm.SendHttpResponse(deny.status, [][2]string{{"content-type", "application/json"}}, deny.body(d.reason), -1) != nil {
		s.resume("local_reply")
		return
	}
	s.finish(d.reason)
	s.r.reporter.Report(s.id, deny.status)
}

func (s *stream) inject(tier string) error {
	switch tier {
	case "high", "middle", "low":
	default:
		tier = "middle"
	}
	if err := proxywasm.ReplaceHttpRequestHeader("x-llm-d-inference-fairness-id", s.hash); err != nil {
		return err
	}
	return proxywasm.ReplaceHttpRequestHeader("x-inference-tier", tier)
}

// Keep failed resumes in the watchdog, but never accept a denial after a resume attempt.
func (s *stream) resume(reason string) {
	s.resuming = true
	err := proxywasm.ResumeHttpRequest()
	if err == nil || err == types.ErrorStatusNotFound {
		s.finish(reason)
	}
}

func (r *root) OnTick() {
	now := time.Now()
	for _, s := range r.pending {
		if s.resuming || !now.Before(s.deadline) {
			r.restore(s)
		}
	}
}

func (r *root) restore(s *stream) {
	defer func() { _ = recover() }()
	if err := proxywasm.SetEffectiveContext(s.id); err != nil {
		if err == types.ErrorStatusNotFound {
			s.finish("closed")
		}
		return
	}
	defer proxywasm.SetEffectiveContext(r.id)
	s.resume("timeout")
}
