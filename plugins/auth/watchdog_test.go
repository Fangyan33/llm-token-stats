package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/proxytest"
	"github.com/tetratelabs/proxy-wasm-go-sdk/proxywasm/types"
)

func TestWatchdogIgnoresLateDenial(t *testing.T) {
	host, reset := proxytest.NewHostEmulator(proxytest.NewEmulatorOption().
		WithVMContext(&vm{}).
		WithVMConfiguration([]byte(`{"service_name":"ai/pool","service_port":8080}`)).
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

func TestIstioAuthUsesSelectedCluster(t *testing.T) {
	host, reset := proxytest.NewHostEmulator(proxytest.NewEmulatorOption().
		WithVMContext(&vm{}).
		WithPluginConfiguration([]byte(`{"enabled":true,"istio":true,"auth_service_cluster":"auth","api_key_header":["Authorization"]}`)))
	defer reset()
	host.StartVM()
	host.StartPlugin()
	headers := [][2]string{{":method", "GET"}, {":path", "/"}}
	if host.CallOnRequestHeaders(host.InitializeHttpContext(), headers, true) != types.ActionContinue {
		t.Fatal("unknown cluster must bypass")
	}
	id := host.InitializeHttpContext()
	if err := host.SetProperty([]string{"cluster_name"}, []byte("outbound|8080|v1|model.ai.svc.cluster.local")); err != nil {
		t.Fatal(err)
	}
	if host.CallOnRequestHeaders(id, headers, true) != types.ActionPause {
		t.Fatal("expected authorization")
	}
	calls := host.GetCalloutAttributesFromContext(id)
	var req request
	if len(calls) != 1 || json.Unmarshal(calls[0].Body, &req) != nil || req.Service != "ai/model" {
		t.Fatal("wrong authorization service")
	}
}
