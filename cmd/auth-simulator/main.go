// 仅供独立 Envoy 集成测试，所有推理池共用公开的合成凭证。
package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

var tiers = func() map[string]string {
	m := make(map[string]string)
	for key, tier := range map[string]string{
		"key-high": "high", "key-high-b": "high", "key-middle": "middle", "key-low": "low",
	} {
		m[fmt.Sprintf("%x", sha256.Sum256([]byte(key)))] = tier
	}
	return m
}()

type decision struct {
	CustomerID   string `json:"customer_id,omitempty"`
	CustomerName string `json:"customer_name,omitempty"`
	Allowed      bool   `json:"allowed"`
	Reason       string `json:"reason"`
	Tier         string `json:"inference_tier,omitempty"`
}

func handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /authorize", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Service string `json:"service"`
			Method  string `json:"method"`
			Path    string `json:"path"`
			Hash    string `json:"api_key_hash"`
		}
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil || json.Unmarshal(data, &req) != nil || req.Service == "" || req.Method == "" || req.Path == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		d := decision{Reason: "service_not_allowed"}
		if req.Hash == "" {
			d.Reason = "missing_api_key"
		} else if tier, ok := tiers[req.Hash]; ok {
			d = decision{Allowed: true, Reason: "authorized", Tier: tier, CustomerID: "test-" + tier, CustomerName: "Test " + tier}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(d)
	})
	return mux
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8082"
	}
	server := http.Server{Addr: "127.0.0.1:" + port, Handler: handler(), ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	log.Fatal(server.ListenAndServe())
}
