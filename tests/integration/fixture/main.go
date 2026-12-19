// Synthetic fixture only: no real authentication or model inference.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	w "github.com/Fangyan33/llm-token-stats/pkg/observationwire"
	"google.golang.org/grpc"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

type raw []byte
type codec struct{}

func (codec) Name() string                    { return "proto" }
func (codec) Marshal(v any) ([]byte, error)   { return []byte(*v.(*raw)), nil }
func (codec) Unmarshal(b []byte, v any) error { *v.(*raw) = append([]byte{}, b...); return nil }

type auth interface{}

func check(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
	var req raw
	if err := dec(&req); err != nil {
		return nil, err
	}
	defer clear(req)
	res := raw(w.Bytes(nil, 1, nil))

	return &res, nil
}
func main() {
	l, _ := net.Listen("tcp", ":9002")
	s := grpc.NewServer(grpc.ForceServerCodec(codec{}))
	s.RegisterService(&grpc.ServiceDesc{ServiceName: "envoy.service.auth.v3.Authorization", HandlerType: (*auth)(nil), Methods: []grpc.MethodDesc{{MethodName: "Check", Handler: check}}}, struct{}{})
	go s.Serve(l)
	http.HandleFunc("/wasm/e2e", func(out http.ResponseWriter, r *http.Request) {
		scenario := r.URL.Query().Get("scenario")
		if scenario == "not_found" {
			out.WriteHeader(404)
			return
		}
		if scenario == "timeout" {
			<-r.Context().Done()
			return
		}
		if scenario == "slow" {
			select {
			case <-time.After(3 * time.Second):
			case <-r.Context().Done():
				return
			}
		}
		if scenario == "corrupt" {
			out.Write([]byte("corrupt-wasm-" + r.URL.Query().Get("nonce")))
			return
		}
		b, err := os.ReadFile("/testdata/gateway-observer-v1.wasm")
		if err != nil {
			out.WriteHeader(503)
			return
		}
		// Valid custom section gives each cold-load probe an uncached digest.
		name := "ecds-v1-" + r.URL.Query().Get("nonce")
		if len(name) > 126 {
			out.WriteHeader(400)
			return
		}
		b = append(b, 0, byte(len(name)+1), byte(len(name)))
		b = append(b, []byte(name)...)
		out.Write(b)
	})
	var coexistenceHits atomic.Uint64
	http.HandleFunc("GET /test/coexistence-hits", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, coexistenceHits.Load())
	})
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "ok") })
	http.HandleFunc("/v1/chat/completions", func(out http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(io.LimitReader(r.Body, 40<<20))
		if err != nil {
			out.WriteHeader(400)
			return
		}
		var req struct {
			Stream  bool `json:"stream"`
			Options struct {
				Include bool `json:"include_usage"`
			} `json:"stream_options"`
			TestCase string `json:"test_case"`
		}
		if json.Unmarshal(b, &req) != nil {
			out.WriteHeader(400)
			return
		}
		if req.TestCase == "coexistence" {
			coexistenceHits.Add(1)
		}
		out.Header().Set("x-test-body-sha256", fmt.Sprintf("%x", sha256.Sum256(b)))
		if req.TestCase == "slow_response" {
			time.Sleep(200 * time.Millisecond)
		}
		if req.Stream {
			out.Header().Set("Content-Type", "text/event-stream")
			out.Header().Set("Trailer", "x-test-end")
			performance := strings.HasPrefix(req.TestCase, "performance")
			if performance {
				fmt.Fprint(out, "data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
				out.(http.Flusher).Flush()
				time.Sleep(80 * time.Millisecond)
			}
			fmt.Fprint(out, "data: {\"model\":\"model-test\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"你好\"}}]}\n\n")
			out.(http.Flusher).Flush()
			if performance {
				time.Sleep(80 * time.Millisecond)
				fmt.Fprint(out, "data: {\"choices\":[{\"index\":1,\"delta\":{\"content\":\"world\"}}]}\n\n")
				out.(http.Flusher).Flush()
				time.Sleep(150 * time.Millisecond)
			} else {
				time.Sleep(20 * time.Millisecond)
			}
			if req.TestCase == "multiple_usage" || req.TestCase == "missing_done" {
				fmt.Fprint(out, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}\n\n")
			}
			if (req.TestCase != "injection" || req.Options.Include) && req.TestCase != "missing_usage" && req.TestCase != "performance_missing_usage" {
				fmt.Fprint(out, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":4,\"total_tokens\":14}}\n\n")
			}
			if req.TestCase != "missing_done" {
				fmt.Fprint(out, "data: [DONE]\n\n")
			}
			out.Header().Set("x-test-end", "done")
		} else {
			out.Header().Set("Content-Type", "application/json")
			fmt.Fprint(out, `{"model":"model-test","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`)
		}
	})
	http.ListenAndServe(":8081", nil)
}
