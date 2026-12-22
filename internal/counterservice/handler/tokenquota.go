package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	quota "github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"
)

type TokenQuotaHandler struct {
	store  *quota.Store
	domain string
	lookup func(context.Context, string) string
}

func RegisterTokenQuota(mux *http.ServeMux, store *quota.Store, domain string) {
	RegisterTokenQuotaWithLookup(mux, store, domain, nil)
}

func RegisterTokenQuotaWithLookup(mux *http.ServeMux, store *quota.Store, domain string, lookup func(context.Context, string) string) {
	h := &TokenQuotaHandler{store: store, domain: domain, lookup: lookup}
	mux.HandleFunc("/token-quota", h.rule)
	mux.HandleFunc("/token-quotas", h.list)
	mux.HandleFunc("/token-quota/usage", h.usage)
	mux.HandleFunc("/token-quota/reset", h.reset)
	mux.HandleFunc(q.CheckPath, h.check)
}
func quotaJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func quotaError(w http.ResponseWriter, status int, message string) {
	quotaJSON(w, status, map[string]string{"error": message})
}
func quotaStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, quota.ErrNotFound) {
		quotaError(w, 404, "rule not found")
	} else {
		quotaError(w, 503, "quota unavailable")
	}
}
func quotaBody(w http.ResponseWriter, r *http.Request, value any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		quotaError(w, 415, "unsupported media type")
		return false
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 128<<10))
	if err != nil {
		quotaError(w, 400, "invalid request body")
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil || fields == nil {
		quotaError(w, 400, "request must be a JSON object")
		return false
	}
	for _, field := range fields {
		if string(field) == "null" {
			quotaError(w, 400, "fields must not be null")
			return false
		}
	}
	if err := strictjson.Decode(data, value); err != nil {
		quotaError(w, 400, "invalid request body")
		return false
	}
	return true
}
func tokenIdentity(service, hash string) error {
	if !upstreamservice.ValidQuotaService(service) {
		return errors.New("service must be a name or namespace/name")
	}
	if hash == "" || hash == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		return errors.New("api_key_hash must identify a non-empty API key")
	}
	if !quota.ValidKeyHash(hash) {
		return errors.New("api_key_hash must be 64 lowercase hexadecimal characters")
	}
	return nil
}
func tokenQuery(r *http.Request) (string, string, error) {
	if err := validateQuery(r, []string{"service", "api_key_hash"}); err != nil {
		return "", "", err
	}
	service, hash := r.URL.Query().Get("service"), r.URL.Query().Get("api_key_hash")
	return service, hash, tokenIdentity(service, hash)
}
func (h *TokenQuotaHandler) rule(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	switch r.Method {
	case http.MethodPut:
		if err := validateQuery(r, nil); err != nil {
			quotaError(w, 400, err.Error())
			return
		}
		var input struct {
			Service string     `json:"service"`
			Hash    string     `json:"api_key_hash"`
			Enabled *bool      `json:"enabled"`
			Periods []q.Period `json:"periods"`
		}
		if !quotaBody(w, r, &input) {
			return
		}
		if err := tokenIdentity(input.Service, input.Hash); err != nil {
			quotaError(w, 400, err.Error())
			return
		}
		if input.Enabled == nil {
			quotaError(w, 400, "enabled is required and must be a boolean")
			return
		}
		if err := q.NormalizePeriods(input.Periods); err != nil {
			quotaError(w, 400, err.Error())
			return
		}
		if err := h.store.Write(ctx, q.Rule{Service: input.Service, APIKeyHash: input.Hash, Enabled: *input.Enabled, Periods: input.Periods}); err != nil {
			quotaStoreError(w, err)
			return
		}
		quotaJSON(w, 200, map[string]string{"status": "ok"})
	case http.MethodGet, http.MethodDelete:
		service, hash, err := tokenQuery(r)
		if err != nil {
			quotaError(w, 400, err.Error())
			return
		}
		if r.Method == http.MethodDelete {
			if err := h.store.Delete(ctx, service, hash); err != nil {
				quotaStoreError(w, err)
				return
			}
			quotaJSON(w, 200, map[string]string{"status": "deleted"})
			return
		}
		result, err := h.store.Get(ctx, q.Digest(service, hash))
		if err != nil {
			quotaStoreError(w, err)
			return
		}
		quotaJSON(w, 200, result)
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		quotaError(w, 405, "method not allowed")
	}
}
func (h *TokenQuotaHandler) list(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		quotaError(w, 405, "method not allowed")
		return
	}
	cursor, limit, err := pagination(r)
	if err != nil {
		quotaError(w, 400, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	items, next, err := h.store.List(ctx, cursor, limit)
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	quotaJSON(w, 200, map[string]any{"configs": items, "cursor": next})
}

type tokenUsageRequest struct {
	Service string  `json:"service"`
	Hash    string  `json:"api_key_hash"`
	User    *string `json:"user_id"`
}

func readTokenUsage(w http.ResponseWriter, r *http.Request, requireUser bool) (tokenUsageRequest, bool) {
	var input tokenUsageRequest
	if r.Method != http.MethodPost {
		quotaError(w, 405, "method not allowed")
		return input, false
	}
	if err := validateQuery(r, nil); err != nil {
		quotaError(w, 400, err.Error())
		return input, false
	}
	if !quotaBody(w, r, &input) {
		return input, false
	}
	if err := tokenIdentity(input.Service, input.Hash); err != nil {
		quotaError(w, 400, err.Error())
		return input, false
	}
	// An explicit empty user is invalid, never an alias for reset-all.
	if (requireUser && input.User == nil) || (input.User != nil && (*input.User == "" || len(*input.User) > 512)) {
		quotaError(w, 400, "user_id must contain 1 to 512 bytes")
		return input, false
	}
	return input, true
}
func (h *TokenQuotaHandler) usage(w http.ResponseWriter, r *http.Request) {
	input, ok := readTokenUsage(w, r, true)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	now, err := h.store.Now(ctx)
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	result, err := h.store.Usage(ctx, input.Service, input.Hash, *input.User, now, true)
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	if !result.Matched {
		quotaJSON(w, 200, map[string]bool{"matched": false})
		return
	}
	quotaJSON(w, 200, result)
}
func (h *TokenQuotaHandler) reset(w http.ResponseWriter, r *http.Request) {
	input, ok := readTokenUsage(w, r, false)
	if !ok {
		return
	}
	user := ""
	if input.User != nil {
		user = *input.User
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	if err := h.store.Reset(ctx, input.Service, input.Hash, user); err != nil {
		quotaStoreError(w, err)
		return
	}
	quotaJSON(w, 200, map[string]string{"status": "ok"})
}

func pagination(r *http.Request) (uint64, int64, error) {
	if err := validateQuery(r, []string{"cursor", "limit"}); err != nil {
		return 0, 0, err
	}
	cursor := uint64(0)
	limit := int64(100)
	var err error
	if r.URL.Query().Has("cursor") {
		cursor, err = strconv.ParseUint(r.URL.Query().Get("cursor"), 10, 64)
		if err != nil || strconv.FormatUint(cursor, 10) != r.URL.Query().Get("cursor") {
			return 0, 0, errors.New("cursor must be an unsigned integer")
		}
	}
	if r.URL.Query().Has("limit") {
		limit, err = strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
		if err != nil || limit < 1 {
			return 0, 0, errors.New("limit must be a positive integer")
		}
	}
	return cursor, limit, nil
}

func (h *TokenQuotaHandler) check(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		quotaError(w, 405, "method_not_allowed")
		return
	}
	var input q.CheckRequest
	if !quotaBody(w, r, &input) {
		return
	}
	if !quota.ValidKeyHash(input.APIKeyHash) || input.StartedMS <= 0 || input.StartedMS > 253402300799999 ||
		len(input.UserID) > 512 || len(input.UpstreamCluster) > 1024 || r.URL.RawQuery != "" {
		quotaError(w, 400, "invalid_argument")
		return
	}
	result := q.Decision{Decision: q.Allow}
	var service string
	if h.lookup != nil {
		if len(input.RequestHost) <= 512 {
			service = h.lookup(r.Context(), input.RequestHost)
		}
	} else {
		service, _, _ = upstreamservice.ParseUpstreamCluster(input.UpstreamCluster, h.domain)
	}
	if !upstreamservice.ValidQuotaService(service) {
		quotaJSON(w, 200, result)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	u, err := h.store.Usage(ctx, service, input.APIKeyHash, input.UserID, input.StartedMS, false)
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	if u.Matched {
		switch {
		case input.UserID == "":
			result.Decision = q.MissingUser
		case u.Used >= u.Limit:
			result.Decision = q.Exhausted
			result.RetryAfterSeconds = max(1, (u.EndMS-time.Now().UnixMilli()+999)/1000)
		}
	}
	quotaJSON(w, 200, result)
}
