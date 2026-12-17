package main

import (
	"testing"
	"time"

	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/proxytest"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func TestWatchdogIgnoresLateDenial(t *testing.T) {
	host, reset := proxytest.NewHostEmulator(proxytest.NewEmulatorOption().
		WithVMContext(&vm{}).
		WithVMConfiguration([]byte(`{"upstream_service":"ai/pool","upstream_port":8080}`)).
		WithPluginConfiguration([]byte(`{"enabled":true,"timeout_ms":1,"auth_service_cluster":"auth","api_key_header":["Authorization"]}`)))
	defer reset()
	host.StartVM()
	host.StartPlugin()
	id := host.InitializeHttpContext()
	if host.CallOnRequestHeaders(id, [][2]string{{":method", "GET"}, {":path", "/"}}, true) != types.ActionPause {
		t.Fatal("did not pause")
	}
	calls := host.GetCalloutAttributesFromContext(id)
	if len(calls) != 1 {
		t.Fatalf("calls = %d", len(calls))
	}
	time.Sleep(3 * time.Millisecond)
	host.Tick()
	if host.GetCurrentHttpStreamAction(id) != types.ActionContinue {
		t.Fatal("watchdog failed to resume request")
	}
	host.CallOnHttpCallResponse(calls[0].CalloutID, [][2]string{{":status", "200"}}, nil, []byte(`{"allowed":false,"reason":"missing_api_key"}`))
	if host.GetSentLocalResponse(id) != nil {
		t.Fatal("late denial")
	}
}
