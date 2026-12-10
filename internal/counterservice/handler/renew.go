package handler

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/internal/counterservice/redis"
)

type RenewHandler struct {
	redisClient *redis.Client
}

func NewRenewHandler(client *redis.Client) *RenewHandler {
	return &RenewHandler{redisClient: client}
}

func (h *RenewHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	writeError := func(status int, message string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(errorResp{Error: message})
	}
	if r.Method != http.MethodPost {
		writeError(http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if err := validateQuery(r, nil); err != nil {
		writeError(http.StatusBadRequest, err.Error())
		return
	}
	var req models.RenewRequest
	if err := decodeJSON(r.Body, &req); err != nil {
		writeError(http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if err := req.Validate(); err != nil {
		writeError(http.StatusBadRequest, err.Error())
		return
	}
	result, err := h.redisClient.Renew(r.Context(), req)
	status := http.StatusOK
	if err != nil && !errors.Is(err, redis.ErrLeaseNotFound) {
		status = http.StatusInternalServerError
		reason := "internal_error"
		if errors.Is(err, redis.ErrRedisUnavailable) {
			status = http.StatusServiceUnavailable
			reason = "redis_unavailable"
		}
		result = &models.RenewResult{Reason: reason, Message: err.Error()}
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(result)
}
