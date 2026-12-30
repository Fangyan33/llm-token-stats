package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path"
	"syscall"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/handler"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
	"github.com/Fangyan33/llm-token-stats/internal/observation"
	"github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
)

func serviceLookup() func(context.Context, string) string {
	raw, set := os.LookupEnv("TOKEN_QUOTA_OBSERVER_CONFIG")
	if !set {
		return nil
	}
	var cfg config.Config
	if strictjson.DecodeConfig([]byte(raw), &cfg) == nil && cfg.Observer.ClusterName != "" {
		if lookup, err := observation.TokenServiceLookup(cfg.Observer); err == nil {
			return lookup
		}
	}
	log.Print("invalid service lookup configuration, bypassing token checks")
	return func(context.Context, string) string { return "" }
}

func main() {
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")
	redisPassword := getEnv("REDIS_PASSWORD", "")
	keyPrefix := getEnv("REDIS_KEY_PREFIX", "rl:")
	port := getEnv("PORT", "8080")

	client := redis.NewLazyClient(redis.Config{
		Addr:      redisAddr,
		Username:  os.Getenv("REDIS_USERNAME"),
		Password:  redisPassword,
		DB:        0,
		KeyPrefix: keyPrefix,
	})
	defer client.Close()
	log.Printf("configured redis at %s; connections are established on demand", redisAddr)
	auditCtx, stopAudit := context.WithCancel(context.Background())
	defer stopAudit()
	go checkStoredConfigs(auditCtx, client)

	clusterDomain := getEnv("KUBERNETES_CLUSTER_DOMAIN", "cluster.local")
	if !models.ValidClusterDomain(clusterDomain) {
		log.Printf("invalid KUBERNETES_CLUSTER_DOMAIN; service recognition disabled, requests fail open")
	}
	acquireHandler := handler.NewAcquireHandlerWithClusterDomain(client, clusterDomain)
	releaseHandler := handler.NewReleaseHandler(client)
	configHandler := handler.NewConfigHandler(client)

	mux := http.NewServeMux()
	mux.Handle("/acquire", acquireHandler)
	mux.Handle("/release", releaseHandler)
	mux.Handle("/renew", handler.NewRenewHandler(client))
	mux.Handle("/conn-quota", configHandler)
	mux.Handle("/conn-quota/usage", configHandler)
	mux.Handle("/conn-quotas", configHandler)
	handler.RegisterTokenQuotaWithLookup(mux, tokenquota.NewStore(client.Rdb(), keyPrefix), clusterDomain, serviceLookup())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	mux.HandleFunc("/wasm/", func(w http.ResponseWriter, r *http.Request) {
		fileName := path.Base(r.URL.Path)
		if fileName == "." || fileName == "/" || fileName == "" {
			http.NotFound(w, r)
			return
		}

		filePath := "./" + fileName
		if _, err := os.Stat(filePath); err != nil {
			http.NotFound(w, r)
			return
		}

		w.Header().Set("Content-Disposition", "attachment; filename="+fileName)
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeFile(w, r, filePath)
	})

	srv := &http.Server{
		Addr:         net.JoinHostPort(os.Getenv("COUNTER_LISTEN_HOST"), port),
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("starting server on port %s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	stopAudit()

	log.Println("shutting down server...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("server shutdown error: %v", err)
	}
	log.Println("server stopped")
}

func checkStoredConfigs(ctx context.Context, client *redis.Client) {
	for ctx.Err() == nil {
		err := client.AuditConfigs(ctx, func(service string, port int, hash string, err error) {
			log.Printf("WARNING service=%q port=%d api_key_hash=%q 当前规则不生效，原因=%v", service, port, hash, err)
		})
		if err == nil || ctx.Err() != nil {
			return
		}
		log.Printf("WARNING 规则检查未完成，原因=%v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
