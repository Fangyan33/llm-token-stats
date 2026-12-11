package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"time"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
)

// ConfigHandler 处理配置管理相关 API
type ConfigHandler struct {
	redisClient *redis.Client
}

// NewConfigHandler 创建实例
func NewConfigHandler(client *redis.Client) *ConfigHandler {
	return &ConfigHandler{redisClient: client}
}

// ServeHTTP 实现 http.Handler，支持多种方法
func (h *ConfigHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	r = r.WithContext(ctx)
	if r.URL.Path == "/conn-quota/usage" {
		h.handleUsage(w, r)
		return
	}
	if r.URL.Path != "/conn-quota" && r.URL.Path != "/conn-quotas" {
		http.NotFound(w, r)
		return
	}
	if r.URL.Path == "/conn-quotas" && r.Method != http.MethodGet {
		h.writeError(w, 405, "method not allowed")
		return
	}
	switch r.Method {
	case http.MethodPut:
		h.handlePutConfig(w, r)
	case http.MethodGet:
		if r.URL.Path == "/conn-quotas" {
			h.handleListConfigs(w, r)
		} else {
			h.handleGetConfig(w, r)
		}
	case http.MethodDelete:
		h.handleDeleteConfig(w, r)
	default:
		h.writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

// handlePutConfig 处理 PUT /conn-quota
func (h *ConfigHandler) handlePutConfig(w http.ResponseWriter, r *http.Request) {
	if err := validateQuery(r, nil); err != nil {
		h.writeError(w, 400, err.Error())
		return
	}
	var req models.ConfigWriteRequest
	if err := decodeJSON(r.Body, &req); err != nil {
		h.writeError(w, 400, err.Error())
		return
	}

	cfg, err := req.Config()
	if err != nil {
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if err := h.redisClient.SetConfig(r.Context(), cfg); err != nil {
		if errors.Is(err, redis.ErrSharedConfigRequired) {
			h.writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	h.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleGetConfig locates a rule by service, port and API key.
func (h *ConfigHandler) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	service, port, apiKey, err := configIdentity(r)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	cfg, err := h.redisClient.GetConfig(r.Context(), service, port, apiKey)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if cfg == nil {
		h.writeError(w, http.StatusNotFound, "config not found")
		return
	}

	h.writeJSON(w, http.StatusOK, cfg)
}

// handleDeleteConfig deletes a service-port rule.
func (h *ConfigHandler) handleDeleteConfig(w http.ResponseWriter, r *http.Request) {
	service, port, apiKey, err := configIdentity(r)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	if err := h.redisClient.DeleteConfig(r.Context(), service, port, apiKey); err != nil {
		if errors.Is(err, redis.ErrSharedConfigInUse) {
			h.writeError(w, http.StatusConflict, err.Error())
			return
		}
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	h.writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

// handleListConfigs 处理 GET /conn-quotas?cursor=0&limit=100
func (h *ConfigHandler) handleListConfigs(w http.ResponseWriter, r *http.Request) {
	cursor, limit, err := pagination(r)
	if err != nil {
		h.writeError(w, 400, err.Error())
		return
	}

	// 默认全量扫描 pattern
	pattern := h.redisClient.Key("service:config:*")

	result, err := h.redisClient.ListConfigs(r.Context(), pattern, cursor, limit)
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	h.writeJSON(w, http.StatusOK, result)
}

// writeError & writeJSON 复用 acquire.go 中的实现（或移动到公共 util）
func (h *ConfigHandler) writeError(w http.ResponseWriter, code int, msg string) {
	h.writeJSON(w, code, map[string]string{"error": msg})
}

func (h *ConfigHandler) writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (h *ConfigHandler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		h.writeError(w, 405, "method not allowed")
		return
	}
	if err := validateQuery(r, nil); err != nil {
		h.writeError(w, 400, err.Error())
		return
	}
	var input struct {
		Service string `json:"service"`
		Port    int    `json:"port"`
		Hash    string `json:"api_key_hash"`
	}
	if err := decodeJSON(r.Body, &input); err != nil {
		h.writeError(w, 400, "invalid request body")
		return
	}
	if err := models.ValidateService(input.Service, input.Port); err != nil {
		h.writeError(w, 400, err.Error())
		return
	}
	if !credentials.ValidAPIKeyHash(input.Hash) {
		h.writeError(w, 400, "api_key_hash is required and must be 64 lowercase hexadecimal characters")
		return
	}
	result, err := h.redisClient.PoolUsage(r.Context(), input.Service, input.Port, input.Hash)
	if err != nil {
		h.writeError(w, 503, "quota unavailable")
		return
	}
	h.writeJSON(w, 200, result)
}
