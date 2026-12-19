package main

import (
	"bytes"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/proxytest"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func injectionHost(t *testing.T, capture bool) (proxytest.HostEmulator, *root) {
	t.Helper()
	return testHostAndRoot(t, "", func(c map[string]any) {
		c["inject_stream_usage_enabled"] = true
		c["request_body_capture_enabled"] = capture
	}, "test", "gateway")
}

func TestInjectUsage(t *testing.T) {
	const stream = `{"stream":true}`
	const want = `{"stream":true,"stream_options":{"include_usage":true}}`
	const optout = `{"stream":true,"stream_options":{"include_usage":false}}`
	h, _ := injectionHost(t, false)
	for _, tc := range []struct{ input, output string }{
		{stream, want}, {optout, optout}, {want, want},
		{`{"stream":true,"stream_options":null}`, want},
		{`{"stream":true,"stream_options":{"x":1}}`, `{"stream":true,"stream_options":{"x":1,"include_usage":true}}`},
		{`{"stream":false}`, `{"stream":false}`}, {"{}", "{}"}, {"{", "{"},
	} {
		id := selectedRequest(h)
		if h.CallOnRequestBody(id, []byte(tc.input), true) != types.ActionContinue || string(h.GetCurrentRequestBody(id)) != tc.output {
			t.Fatal("incorrect injection")
		}
		h.CompleteHttpContext(id)
	}
	for _, op := range []string{"read_request_body", "replace_request_body"} {
		id := selectedRequest(h)
		proxytest.FailNextHostCalls(op, 1)
		if h.CallOnRequestBody(id, []byte(stream), true) != types.ActionContinue || string(h.GetCurrentRequestBody(id)) != stream || proxytest.RemainingHostFailures(op) != 0 {
			t.Fatal(op)
		}
		h.CompleteHttpContext(id)
	}
}

func TestInjectionSplit(t *testing.T) {
	for _, capture := range []bool{false, true} {
		t.Run(strconv.FormatBool(capture), func(t *testing.T) {
			h, r := injectionHost(t, capture)
			id := selectedRequest(h)
			for _, part := range []string{`{"stream"`, ":tr"} {
				if h.CallOnRequestBody(id, []byte(part), false) != types.ActionPause {
					t.Fatal("not paused")
				}
			}
			if h.CallOnRequestBody(id, []byte("ue}"), true) != types.ActionContinue || string(h.GetCurrentRequestBody(id)) != `{"stream":true,"stream_options":{"include_usage":true}}` {
				t.Fatal("split injection")
			}
			for _, s := range r.states {
				if s.offset[0] != 15 || capture && (!s.requestComplete || s.requestCaptured != 15) {
					t.Fatal("duplicated capture")
				}
			}
			if len(r.paused) != 0 || r.injectionBudget.used[0] != 0 {
				t.Fatal("retained budget")
			}
			h.CompleteHttpContext(id)
		})
	}
}

func TestInjectionLimits(t *testing.T) {
	h, r := injectionHost(t, false)
	for _, n := range []int{injectionLimit, injectionLimit + 1} {
		id := selectedRequest(h)
		b := []byte(`{"stream":true}` + strings.Repeat(" ", n-15))
		if h.CallOnRequestBody(id, b[:9], false) != types.ActionPause || h.CallOnRequestBody(id, b[9:], true) != types.ActionContinue || bytes.Equal(h.GetCurrentRequestBody(id), b) != (n > injectionLimit) {
			t.Fatal("boundary", n)
		}
		h.CompleteHttpContext(id)
	}
	if !r.injectionBudget.take(injectionPodLimit, 0, 0) {
		t.Fatal("claim")
	}
	id := selectedRequest(h)
	if h.CallOnRequestBody(id, []byte("{"), false) != types.ActionContinue {
		t.Fatal("paused over budget")
	}
	r.injectionBudget.give(injectionPodLimit, 0, 0)
	h.CompleteHttpContext(id)
}

func TestInjectionRecovery(t *testing.T) {
	h, r := injectionHost(t, false)
	for _, op := range []string{"disconnect", "effective_context", "continue_request", "trailers"} {
		id := selectedRequest(h)
		if h.CallOnRequestBody(id, []byte("{"), false) != types.ActionPause {
			t.Fatal("not paused")
		}
		switch op {
		case "disconnect":
		case "trailers":
			h.CallOnRequestTrailers(id, nil)
		default:
			r.paused[id].resumeAt = time.Now().Add(-time.Second)
			proxytest.FailNextHostCalls(op, 1)
			h.Tick()
			h.Tick()
			if h.GetCurrentHttpStreamAction(id) != types.ActionContinue || len(r.paused) != 0 {
				t.Fatal(op)
			}
		}
		h.CompleteHttpContext(id)
		if len(r.paused) != 0 || r.injectionBudget.used[0] != 0 {
			t.Fatal("retained", op)
		}
	}
}

func TestInjectionHeaders(t *testing.T) {
	h, _ := injectionHost(t, false)
	for _, tc := range []struct {
		media, encoding, length string
		inject                  bool
	}{
		{"application/json; charset=utf-8", "identity", "15", true},
		{"application/json", "gzip", "15", false},
		{"application/json", "identity", "524289", false},
		{"text/plain", "identity", "15", false},
	} {
		id := h.InitializeHttpContext()
		headers := [][2]string{{":method", "POST"}, {":path", "/v1/chat/completions?q=1"}, {":authority", "model.example.invalid"}, {"content-type", tc.media}, {"content-encoding", tc.encoding}, {"content-length", tc.length}}
		if h.CallOnRequestHeaders(id, headers, false) != types.ActionContinue {
			t.Fatal("paused headers")
		}
		kept := false
		for _, kv := range h.GetCurrentRequestHeaders(id) {
			if kv[0] == "content-length" {
				kept = true
			}
		}
		if kept == tc.inject {
			t.Fatal("content-length handling", tc)
		}
		body := []byte(`{"stream":true}`)
		if h.CallOnRequestBody(id, body, true) != types.ActionContinue || bytes.Equal(h.GetCurrentRequestBody(id), body) == tc.inject {
			t.Fatal("unexpected rewrite", tc)
		}
		h.CompleteHttpContext(id)
	}
}
