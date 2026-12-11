//go:build integration

package integration

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	pb "github.com/Fangyan33/llm-token-stats/gen/observation/v1"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"google.golang.org/grpc"
)

// Only the observation sink is synthetic; the pinned real Envoy forwards each
// business request to the normal model fixture while emitting actual Wasm frames.
type apiKeyFrameSink struct {
	pb.UnimplementedObservationServiceServer
	starts chan *pb.Start
}

func (s *apiKeyFrameSink) Observe(stream grpc.BidiStreamingServer[pb.ObservationBatch, pb.ObservationAckBatch]) error {
	for {
		batch, err := stream.Recv()
		if err != nil {
			return err
		}
		ack := &pb.ObservationAckBatch{AcceptedBatchSeq: batch.BatchSeq}
		for _, capture := range batch.Frames {
			frame := capture.Frame
			if start := frame.GetStart(); start != nil {
				s.starts <- start
			}
			if frame.GetStart() != nil || frame.GetEnd() != nil {
				ack.Acks = append(ack.Acks, &pb.CaptureAck{CaptureId: capture.CaptureId, Ack: &pb.ObservationAck{ObservationId: fmt.Sprintf("00000000-0000-4000-8000-%012x", capture.CaptureId), AcceptedFrameSeq: frame.FrameSeq, CloseStream: frame.GetEnd() != nil, Reason: map[bool]string{false: "accepted", true: "finalized"}[frame.GetEnd() != nil]}})
			}
		}
		if err := stream.Send(ack); err != nil {
			return err
		}
	}
}

func TestAPIKeyHeadersThroughGateway(t *testing.T) {
	bootstrap, err := os.ReadFile("../../dist/envoy.remote.json")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	sink := &apiKeyFrameSink{starts: make(chan *pb.Start, 64)}
	server := grpc.NewServer()
	pb.RegisterObservationServiceServer(server, sink)
	go server.Serve(listener)
	defer server.Stop()
	for _, mode := range []string{"ordered", "authorization", "missing", "null", "empty"} {
		t.Run(mode, func(t *testing.T) {
			cfg := requestCaptureConfig(t, bootstrap, false)
			resources := cfg["static_resources"].(map[string]any)
			resources["clusters"] = append(resources["clusters"].([]any), map[string]any{
				"name": "api-key-frame-sink", "connect_timeout": "1s", "type": "STATIC", "http2_protocol_options": map[string]any{},
				"load_assignment": map[string]any{"cluster_name": "api-key-frame-sink", "endpoints": []any{map[string]any{"lb_endpoints": []any{map[string]any{"endpoint": map[string]any{"address": map[string]any{"socket_address": map[string]any{"address": os.Getenv("POD_IP"), "port_value": listener.Addr().(*net.TCPAddr).Port}}}}}}}},
			})
			hcm := resources["listeners"].([]any)[0].(map[string]any)["filter_chains"].([]any)[0].(map[string]any)["filters"].([]any)[0].(map[string]any)["typed_config"].(map[string]any)
			configuration := hcm["http_filters"].([]any)[1].(map[string]any)["typed_config"].(map[string]any)["config"].(map[string]any)["configuration"].(map[string]any)
			var settings map[string]any
			json.Unmarshal([]byte(configuration["value"].(string)), &settings)
			settings["observer_cluster"] = "api-key-frame-sink"
			switch mode {
			case "ordered":
				settings["api_key_header"] = []string{"X-API-Key", "Authorization"}
			case "authorization":
				settings["api_key_header"] = []string{"Authorization"}
			case "missing":
				delete(settings, "api_key_header")
			case "null":
				settings["api_key_header"] = nil
			case "empty":
				settings["api_key_header"] = []string{}
			}
			encoded, _ := json.Marshal(settings)
			configuration["value"] = string(encoded)
			base, _, stop := startEnvoy(t, cfg, true)
			defer stop()
			for _, probe := range []string{"priority", "missing", "duplicate", "space", "comma", "oversize", "basic", "all-invalid"} {
				t.Run(probe, func(t *testing.T) {
					req, _ := http.NewRequest("POST", base+"/v1/chat/completions", strings.NewReader(`{"model":"fixture","stream":false}`))
					req.Host = "model.example.invalid"
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("Authorization", "bEaReR   fallback-key")
					req.Header.Set("x-api-key", "raw-key")
					switch probe {
					case "missing":
						req.Header.Del("x-api-key")
					case "duplicate":
						req.Header.Add("x-api-key", "other-key")
					case "space":
						req.Header.Set("x-api-key", "Bearer raw-key")
					case "comma":
						req.Header.Set("x-api-key", "one,two")
					case "oversize":
						req.Header.Set("x-api-key", strings.Repeat("a", 4097))
					case "basic":
						req.Header.Set("Authorization", "Basic raw-key")
					case "all-invalid":
						req.Header.Set("x-api-key", "one,two")
						req.Header.Set("Authorization", "Bearer one,Bearer two")
					}
					want := ""
					if mode == "ordered" {
						want = "fallback-key"
						if probe == "priority" || probe == "basic" {
							want = "raw-key"
						}
						if probe == "all-invalid" {
							want = ""
						}
					}
					if mode == "authorization" && probe != "basic" && probe != "all-invalid" {
						want = "fallback-key"
					}
					res, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
					if err != nil {
						t.Fatal(err)
					}
					_, readErr := io.Copy(io.Discard, res.Body)
					res.Body.Close()
					if readErr != nil || res.StatusCode != 200 {
						t.Fatal("business forwarding failed", res.StatusCode, readErr)
					}
					select {
					case start := <-sink.starts:
						if string(start.ApiKey) != want {
							t.Fatal("wrong credential selected")
						}
						if identity := start.GetQuotaIdentity(); identity != nil && identity.ApiKeyHash != credentials.HashAPIKey([]byte(want)) {
							t.Fatal("quota hash differs from selected key")
						}
						clear(start.ApiKey)
					case <-time.After(5 * time.Second):
						t.Fatal("Wasm did not emit a start frame")
					}
				})
			}
		})
	}
}
