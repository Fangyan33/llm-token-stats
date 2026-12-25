package wasmrejection

import (
	"encoding/binary"
	"strings"
	"time"

	w "github.com/Fangyan33/llm-token-stats/pkg/observationwire"
	"github.com/Fangyan33/llm-token-stats/pkg/requesthost"
	"github.com/Fangyan33/llm-token-stats/pkg/requestid"
	"github.com/Fangyan33/llm-token-stats/pkg/routeinfo"
	"github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"
	"github.com/Fangyan33/llm-token-stats/pkg/wasmenv"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm"
)

// Reporter belongs to a single plugin root on a single Envoy worker.
type Reporter struct {
	Root     uint32
	Cluster  string
	Pool     upstreamservice.Pool
	Upstream string
	pending  int
}

func property(path ...string) string {
	b, _ := proxywasm.GetProperty(path)
	return string(b)
}

func instance() string {
	ns, name := property("node", "metadata", "NAMESPACE"), property("node", "metadata", "NAME")
	if ns == "" && name == "" {
		ns, _ = wasmenv.Lookup("GATEWAY_POD_NAMESPACE")
		name, _ = wasmenv.Lookup("GATEWAY_POD_NAME")
	}
	if ns == "" || name == "" || len(ns)+len(name) > 127 {
		return "unknown"
	}
	return ns + "/" + name
}

func dropped() {
	proxywasm.DefineCounterMetric("gateway_rejections_dropped").Increment(1)
}

// Report is called only after SendHttpResponse succeeded. Retain no request
// context in the callback: the business stream may already be gone by then.
func (r *Reporter) Report(id, code uint32) {
	if r.Cluster == "" {
		return
	}
	defer func() { _ = recover() }()
	if r.pending >= 32 || len(r.Cluster) > 512 || code < 400 || code > 599 {
		dropped()
		return
	}
	now := time.Now().UnixMilli()
	start := now
	if raw, err := proxywasm.GetProperty([]string{"request", "time"}); err == nil && len(raw) == 8 {
		if ms := int64(binary.LittleEndian.Uint64(raw)) / 1e6; ms > 0 && ms <= now {
			start = ms
		}
	}
	upstream := r.Upstream
	if upstream == "" {
		upstream = property("cluster_name")
	}
	if len(upstream) > 1024 {
		upstream = ""
	}
	header := func(name string) string { return property("request", "headers", name) }
	// Unary gRPC over the Observer HTTP/2 cluster. The SDK's HTTP callout
	// provides a host-enforced timeout even after the local reply completes.
	b := w.UInt(make([]byte, 5, 512), 1, uint64(start))
	b = w.UInt(b, 2, uint64(now))
	b = w.UInt(b, 3, uint64(code))
	b = w.String(b, 8, requesthost.Normalize(header(":authority")))
	if x := header("x-request-id"); requestid.Valid(x) {
		b = w.String(b, 9, x)
	}
	b = w.String(b, 10, upstream)
	b = w.String(b, 11, instance())
	b = w.String(b, 12, routeinfo.Name(property("route_name")))
	b = w.String(b, 13, r.Pool.ServiceID)
	b = w.String(b, 14, r.Pool.ProviderID)
	b = w.String(b, 15, r.Pool.ProviderName)
	binary.BigEndian.PutUint32(b[1:5], uint32(len(b)-5))
	authority := r.Cluster
	if parts := strings.Split(r.Cluster, "|"); len(parts) == 4 {
		authority = parts[3] + ":" + parts[1]
	}
	if proxywasm.SetEffectiveContext(r.Root) != nil {
		dropped()
		return
	}
	defer proxywasm.SetEffectiveContext(id)
	_, err := proxywasm.DispatchHttpCall(r.Cluster, [][2]string{
		{":method", "POST"}, {":authority", authority}, {":path", "/metering.v1.ObservationService/ReportRejection"},
		{"content-type", "application/grpc"}, {"te", "trailers"},
	}, b, nil, 200, r.done)
	if err != nil {
		dropped()
		return
	}
	r.pending++
}

func (r *Reporter) done(_, size, _ int) {
	defer func() { _ = recover() }()
	r.pending--
	// Only an empty RejectionAck has a five-byte response frame.
	if size != 5 {
		dropped()
	}
}
