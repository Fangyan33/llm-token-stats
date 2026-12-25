package plugin

import (
	"encoding/binary"
	"encoding/json"
	"strconv"
	"time"

	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"github.com/Fangyan33/llm-token-stats/pkg/requestmeta"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func (h *httpContext) continueConcurrent(cluster string) types.Action {
	if cluster == "" || !h.root.asyncDistributed || !h.root.renewalReady {
		return types.ActionContinue
	}
	return h.dispatchAcquire(cluster, h.distributedAPIKey)
}

func (h *httpContext) dispatchToken(upstream, apiKey, host string) bool {
	start, err := proxywasm.GetProperty([]string{"request", "time"})
	if err != nil || len(start) != 8 {
		return false
	}
	ms := int64(binary.LittleEndian.Uint64(start)) / int64(time.Millisecond)
	if ms <= 0 {
		return false
	}
	user := ""
	if len(h.root.cfg.UserIDHeader) > 0 {
		headers, err := proxywasm.GetHttpRequestHeaders()
		if err != nil {
			return false
		}
		user = requestmeta.UserID(headers, h.root.cfg.UserIDHeader)
	}
	cfg := h.root.cfg.TokenQuota
	body, err := json.Marshal(q.CheckRequest{RequestHost: host, APIKeyHash: credentials.HashAPIKey([]byte(apiKey)), UserID: user, UpstreamCluster: upstream, StartedMS: ms})
	if err != nil {
		return false
	}
	timeout := calloutTimeout(cfg.TimeoutMS)
	h.tokenDeadline = h.root.currentTime().Add(time.Duration(timeout) * time.Millisecond)
	h.tokenCluster = upstream
	if h.root.pendingTokens == nil {
		h.root.pendingTokens = make(map[uint32]*httpContext)
	}
	h.root.pendingTokens[h.contextID] = h
	h.root.configureRenewalTimer()
	if !h.root.renewalReady {
		h.clearPendingToken()
		return false
	}
	_, err = h.root.dispatchCall(cfg.Cluster, [][2]string{{":method", "POST"}, {":authority", cfg.Cluster}, {":path", q.CheckPath}, {"content-type", "application/json"}}, body, nil, timeout, h.onTokenResponse)
	if err != nil {
		h.clearPendingToken()
		return false
	}
	return true
}

func (h *httpContext) clearPendingToken() {
	if h.root != nil {
		delete(h.root.pendingTokens, h.contextID)
	}
}

func (h *httpContext) finishToken() {
	h.clearPendingToken()
	if h.continueConcurrent(h.tokenCluster) == types.ActionContinue {
		resume := h.root.resumeRequest
		if resume == nil {
			resume = proxywasm.ResumeHttpRequest
		}
		if err := resume(); err != nil {
			// Retry resuming without repeating either policy decision.
			h.acquirePending = true
			h.acquireDeadline = h.root.currentTime()
			if h.root.pendingAcquires == nil {
				h.root.pendingAcquires = make(map[uint32]*httpContext)
			}
			h.root.pendingAcquires[h.contextID] = h
		}
	}
}

func (h *httpContext) onTokenResponse(_, size, _ int) {
	if h.root.pendingTokens[h.contextID] != h {
		return
	}
	if h.root.currentTime().Before(h.tokenDeadline) && size > 0 && size <= 1024 {
		headersIn, err := proxywasm.GetHttpCallResponseHeaders()
		var status string
		for _, header := range headersIn {
			if header[0] == ":status" {
				status = header[1]
			}
		}
		if err == nil && status == "200" {
			body, err := proxywasm.GetHttpCallResponseBody(0, size)
			var decision q.Decision
			if err == nil && json.Unmarshal(body, &decision) == nil {
				code := uint32(0)
				message := ""
				headers := [][2]string{{"content-type", "text/plain; charset=utf-8"}}
				switch {
				case decision.Decision == q.MissingUser && decision.RetryAfterSeconds == 0:
					code = 400
					message = "Missing user-id header"
				case decision.Decision == q.Exhausted && decision.RetryAfterSeconds > 0:
					code = 429
					message = "Token quota exceeded"
					headers = append(headers, [2]string{"retry-after", strconv.FormatInt(decision.RetryAfterSeconds, 10)})
				}
				if code != 0 {
					send := h.root.sendResponse
					if send == nil {
						send = proxywasm.SendHttpResponse
					}
					if send(code, headers, []byte(message), -1) == nil {
						h.clearPendingToken()
						h.root.reporter.Report(h.contextID, code)
						return
					}
				}
			}
		}
	}
	h.finishToken()
}
