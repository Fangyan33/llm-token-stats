package plugin

import (
	"testing"
	"time"

	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func TestHTTPContextRejectReturnsContinueWhenRootNil(t *testing.T) {
	h := &httpContext{}

	if got := h.reject(); got != types.ActionContinue {
		t.Fatalf("reject() action = %v, want %v", got, types.ActionContinue)
	}
}

func TestHTTPContextRejectReturnsContinueWhenSendResponseFails(t *testing.T) {
	h := &httpContext{root: &rootContext{}}

	if got := h.reject(); got != types.ActionContinue {
		t.Fatalf("reject() action = %v, want %v", got, types.ActionContinue)
	}
}

func TestDefaultConcurrentRejectionMessage(t *testing.T) {
	root, host, _ := newRenewalHost(t, nil)
	id := beginRenewalRequest(t, host)
	call := host.GetCalloutAttributesFromContext(id)[0]
	host.CallOnHttpCallResponse(call.CalloutID, [][2]string{{":status", "200"}}, nil,
		[]byte(`{"allowed":false,"reason":"limit_exceeded"}`))
	response := host.GetSentLocalResponse(id)
	if response == nil || response.StatusCode != 429 || string(response.Data) != "Concurrent request limit exceeded" {
		t.Fatalf("unexpected concurrent rejection: %+v", response)
	}
	if root.cfg.ErrorResponse.Message != "Concurrent request limit exceeded" {
		t.Fatal("unexpected default configuration")
	}
}

func TestTokenRejectionMessages(t *testing.T) {
	for _, test := range []struct {
		name     string
		decision string
		code     uint32
		message  string
	}{
		{"quota", `{"decision":"quota_exhausted","retry_after_seconds":60}`, 429, "Token quota exceeded"},
		{"user", `{"decision":"missing_user_id"}`, 400, "Missing user-id header"},
	} {
		t.Run(test.name, func(t *testing.T) {
			root, host, now := newRenewalHost(t, nil)
			id := host.InitializeHttpContext()
			h := &httpContext{root: root, contextID: id, tokenDeadline: now.Add(time.Second)}
			root.pendingTokens = map[uint32]*httpContext{id: h}
			root.sendResponse = func(code uint32, headers [][2]string, body []byte, _ int32) error {
				if code != test.code || string(body) != test.message {
					t.Errorf("response = %d %q, want %d %q", code, body, test.code, test.message)
				}
				return nil
			}
			root.dispatchHTTPCall = nil
			// Use an actual host callout so the callback reads the response buffer.
			call, err := root.dispatchCall("counter-service", [][2]string{{":method", "POST"}, {":path", "/token-quotas/check"}}, nil, nil, 1000, h.onTokenResponse)
			if err != nil {
				t.Fatal(err)
			}
			host.CallOnHttpCallResponse(call, [][2]string{{":status", "200"}}, nil, []byte(test.decision))
			if root.pendingTokens[id] != nil {
				t.Fatal("token rejection was not completed")
			}
		})
	}
}
