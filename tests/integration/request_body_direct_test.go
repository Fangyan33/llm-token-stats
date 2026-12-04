//go:build integration

package integration

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	pb "github.com/Fangyan33/llm-token-stats/gen/observation/v1"
	"github.com/Fangyan33/llm-token-stats/internal/doris"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/observation"
	"github.com/Fangyan33/llm-token-stats/internal/requestbody"
	"google.golang.org/grpc"
)

func TestRequestBodyDirectToDoris(t *testing.T) {
	t.Setenv("DORIS_DSN", dsn)
	c := directConfig(t.TempDir(), "doris")
	c.Observer.ProducerID = "request-body-direct-test"
	c.Observer.ClusterName = "kind"
	c.Observer.DeploymentEnvironment = "stg"
	c.Observer.AcceptedAdapters = []string{"chat_completions_v1"}
	c.Observer.RequestTokenizerWorkers = 1
	c.Observer.RequestBodyValueMaxBytes = 12
	c.Observer.RequestBodySelectors = []requestbody.Selector{
		{Alias: "tenant", Path: "/metadata/request_body_test/tenant"},
		{Alias: "options", Path: "/metadata/request_body_test/options"},
	}
	if err := c.ObserverDefaults(); err != nil {
		t.Fatal(err)
	}
	store, err := doris.New(c.Doris)
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB.Close()
	p := startDirectProducer(t, c, store)
	defer p.Close()
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	observer := &observation.Server{Cfg: c.Observer, Sink: p, Health: &health.State{}}
	defer observer.CloseRequestTokens()
	server := grpc.NewServer(grpc.ForceServerCodec(observation.Codec{}), grpc.MaxRecvMsgSize(32768))
	pb.RegisterObservationServiceServer(server, observer)
	go server.Serve(listener)
	defer server.GracefulStop()

	bootstrap, err := os.ReadFile("../../dist/envoy.remote.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg := requestCaptureConfig(t, bootstrap, true)
	clusters := cfg["static_resources"].(map[string]any)["clusters"].([]any)
	for _, item := range clusters {
		cluster := item.(map[string]any)
		if cluster["name"] == "observer" {
			endpoint := cluster["load_assignment"].(map[string]any)["endpoints"].([]any)[0].(map[string]any)["lb_endpoints"].([]any)[0].(map[string]any)["endpoint"].(map[string]any)
			endpoint["address"] = map[string]any{"socket_address": map[string]any{"address": os.Getenv("POD_IP"), "port_value": listener.Addr().(*net.TCPAddr).Port}}
		}
	}
	base, _, stop := startEnvoy(t, cfg, true)
	defer stop()
	xid := uuid(t)
	body := []byte(`{"model":"fixture","messages":42,"metadata":{"request_body_test":{"tenant":"团队🙂组xyz","options":[true,false]}}}`)
	req, err := http.NewRequest("POST", base+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Host = "model.example.invalid"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-request-id", xid)
	res, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if err != nil || res.StatusCode != http.StatusOK || res.Header.Get("x-test-body-sha256") != fmt.Sprintf("%x", sha256.Sum256(body)) {
		t.Fatalf("request forwarding: %d %v", res.StatusCode, err)
	}
	eventually(t, func() bool {
		var count int
		return store.DB.QueryRow("SELECT COUNT(*) FROM events_raw WHERE x_request_id=?", xid).Scan(&count) == nil && count == 2
	})
	checkStoredRequestBody(t, store.DB, xid, true, true)
}
