package main

import (
	"strconv"
	"strings"
	"time"

	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

const (
	injectionLimit    = 512 << 10
	injectionPodLimit = 128 << 20
	injectionWait     = 500 * time.Millisecond
)

func (h *httpContext) prepareInjection() {
	path, _, _ := strings.Cut(header(":path"), "?")
	media, _, _ := strings.Cut(header("content-type"), ";")
	if path != "/v1/chat/completions" || !strings.EqualFold(strings.TrimSpace(media), "application/json") {
		return
	}
	encoding, err := proxywasm.GetHttpRequestHeader("content-encoding")
	if err != nil && err != types.ErrorStatusNotFound || encoding != "" && !strings.EqualFold(encoding, "identity") {
		return
	}
	length, err := proxywasm.GetHttpRequestHeader("content-length")
	if err == nil {
		n, e := strconv.ParseUint(length, 10, 64)
		if e != nil || n == 0 || n > injectionLimit || proxywasm.RemoveHttpRequestHeader("content-length") != nil {
			return
		}
	} else if err != types.ErrorStatusNotFound {
		return
	}
	h.inject = true
}

func (h *httpContext) finishInjection() {
	h.inject = false
	if h.resumeAt.IsZero() {
		return
	}
	delete(h.root.paused, h.id)
	h.root.injectionBudget.give(injectionLimit, 0, 0)
	h.resumeAt = time.Time{}
	h.buffered = 0
}

func (h *httpContext) injectUsage(n int, eos bool) types.Action {
	now := time.Now()
	if n < h.buffered || n > injectionLimit || (!h.resumeAt.IsZero() && !now.Before(h.resumeAt)) {
		h.finishInjection()
		return types.ActionContinue
	}
	if !eos {
		if h.resumeAt.IsZero() {
			// Reserve the full possible buffer before asking Envoy to retain any bytes.
			if !h.root.injectionBudget.take(injectionLimit, 0, 0) {
				h.inject = false
				return types.ActionContinue
			}
			h.resumeAt = now.Add(injectionWait)
			h.root.paused[h.id] = h
		}
		h.buffered = n
		return types.ActionPause
	}
	defer h.finishInjection()
	body, err := proxywasm.GetHttpRequestBody(0, n)
	if err != nil || len(body) != n || n == 0 {
		return types.ActionContinue
	}
	defer clear(body)
	// The limit applies to client input. Allow space for the inserted option.
	out, err := strictjson.RewriteUsage(body, injectionLimit+64)
	if err == nil && len(out) > n {
		_ = proxywasm.ReplaceHttpRequestBody(out)
	}
	return types.ActionContinue
}

func (r *root) resumeExpired(all bool) {
	if len(r.paused) == 0 {
		return
	}
	now := time.Now()
	for _, h := range r.paused {
		if !all && now.Before(h.resumeAt) {
			continue
		}
		if proxywasm.SetEffectiveContext(h.id) != nil {
			continue
		}
		err := proxywasm.ResumeHttpRequest()
		if err == nil {
			h.finishInjection()
		}
		if proxywasm.SetEffectiveContext(r.id) != nil {
			return
		}
	}
}
