package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	quota "github.com/Fangyan33/llm-token-stats/internal/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/Fangyan33/llm-token-stats/pkg/upstreamservice"
)

type TokenQuotaHandler struct {
	store  *quota.Store
	domain string
}

func RegisterTokenQuota(mux *http.ServeMux, store *quota.Store, domain string) {
	h := &TokenQuotaHandler{store: store, domain: domain}
	mux.HandleFunc("/token-quotas", h.list)
	mux.HandleFunc(q.CheckPath, h.check)
	mux.HandleFunc("/token-quotas/{namespace}/{name}/{hash}", h.rule)
	mux.HandleFunc("/token-quotas/{namespace}/{name}/{hash}/usage", h.usage)
}

func quotaJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func quotaError(w http.ResponseWriter, status int, code string) {
	quotaJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": code}})
}

func quotaStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, quota.ErrNotFound):
		quotaError(w, 404, "rule_not_found")
	case errors.Is(err, quota.ErrRevision):
		quotaError(w, 412, "revision_mismatch")
	default:
		quotaError(w, 503, "quota_unavailable")
	}
}

func quotaBody(w http.ResponseWriter, r *http.Request, value any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		quotaError(w, 415, "unsupported_media_type")
		return false
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 128<<10))
	if err != nil || strictjson.Decode(data, value) != nil {
		quotaError(w, 400, "invalid_argument")
		return false
	}
	return true
}

func quotaID(w http.ResponseWriter, r *http.Request) (string, string, bool) {
	service := r.PathValue("namespace") + "/" + r.PathValue("name")
	hash := r.PathValue("hash")
	if upstreamservice.ValidateService(service, 1) != nil || !credentials.ValidAPIKeyHash(hash) || r.URL.RawQuery != "" {
		quotaError(w, 400, "invalid_argument")
		return "", "", false
	}
	return service, hash, true
}

func quotaVersion(w http.ResponseWriter, r *http.Request) (int64, bool) {
	match, none := r.Header.Values("If-Match"), r.Header.Values("If-None-Match")
	if len(match) == 0 && len(none) == 0 {
		quotaError(w, 428, "precondition_required")
		return 0, false
	}
	if len(none) == 1 && none[0] == "*" && len(match) == 0 && r.Method == http.MethodPut {
		return 0, true
	}
	if len(match) == 1 && len(none) == 0 && len(match[0]) >= 3 {
		raw := match[0]
		v, err := strconv.ParseInt(raw[1:len(raw)-1], 10, 64)
		if err == nil && v > 0 && fmt.Sprintf("%q", strconv.FormatInt(v, 10)) == raw {
			return v, true
		}
	}
	quotaError(w, 400, "invalid_argument")
	return 0, false
}

func (h *TokenQuotaHandler) rule(w http.ResponseWriter, r *http.Request) {
	service, hash, ok := quotaID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	var result q.Rule
	var err error
	status := 200
	switch r.Method {
	case http.MethodGet:
		result, err = h.store.Get(ctx, q.Digest(service, hash))
	case http.MethodPut, http.MethodDelete:
		expected, ok := quotaVersion(w, r)
		if !ok {
			return
		}
		target := q.Rule{Service: service, APIKeyHash: hash, Enabled: r.Method == http.MethodPut}
		if target.Enabled {
			var body struct {
				Periods []struct {
					Start json.RawMessage `json:"start"`
					End   json.RawMessage `json:"end"`
					Limit *int64          `json:"max_tokens"`
				} `json:"periods"`
			}
			if !quotaBody(w, r, &body) {
				return
			}
			for _, p := range body.Periods {
				var period q.Period
				if p.Limit == nil || ((p.Start == nil) != (p.End == nil)) ||
					(p.Start != nil && (json.Unmarshal(p.Start, &period.Start) != nil || json.Unmarshal(p.End, &period.End) != nil || period.Start == "" || period.End == "")) {
					quotaError(w, 400, "invalid_argument")
					return
				}
				period.MaxTokens = *p.Limit
				target.Periods = append(target.Periods, period)
			}
			if q.NormalizePeriods(target.Periods) != nil {
				quotaError(w, 400, "invalid_argument")
				return
			}
		}
		result, err = h.store.Write(ctx, target, expected)
		if err == nil && expected == 0 {
			status = 201
			w.Header().Set("Location", r.URL.EscapedPath())
		}
	default:
		w.Header().Set("Allow", "GET, PUT, DELETE")
		quotaError(w, 405, "method_not_allowed")
		return
	}
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	w.Header().Set("ETag", fmt.Sprintf("%q", strconv.FormatInt(result.Revision, 10)))
	quotaJSON(w, status, result)
}

func (h *TokenQuotaHandler) list(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		quotaError(w, 405, "method_not_allowed")
		return
	}
	if validateQuery(r, []string{"cursor", "limit"}) != nil {
		quotaError(w, 400, "invalid_argument")
		return
	}
	limit := int64(50)
	cursor := r.URL.Query().Get("cursor")
	if r.URL.Query().Has("limit") {
		var err error
		limit, err = strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
		if err != nil || limit < 1 || limit > 200 {
			quotaError(w, 400, "invalid_argument")
			return
		}
	}
	if r.URL.Query().Has("cursor") && !credentials.ValidAPIKeyHash(cursor) {
		quotaError(w, 400, "invalid_argument")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	items, next, err := h.store.List(ctx, cursor, limit)
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	quotaJSON(w, 200, map[string]any{"items": items, "next_cursor": next})
}

func (h *TokenQuotaHandler) usage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		quotaError(w, 405, "method_not_allowed")
		return
	}
	service, hash, ok := quotaID(w, r)
	if !ok {
		return
	}
	var input struct {
		User string `json:"user_id"`
	}
	if !quotaBody(w, r, &input) {
		return
	}
	if input.User == "" || len(input.User) > 512 {
		quotaError(w, 400, "invalid_argument")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	now, err := h.store.Now(ctx)
	if err != nil {
		quotaStoreError(w, err)
		return
	}
	result, err := h.store.Usage(ctx, service, hash, input.User, now, true)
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

func (h *TokenQuotaHandler) check(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		quotaError(w, 405, "method_not_allowed")
		return
	}
	var input q.CheckRequest
	if !quotaBody(w, r, &input) {
		return
	}
	if !credentials.ValidAPIKeyHash(input.APIKeyHash) || input.StartedMS <= 0 || input.StartedMS > 253402300799999 ||
		len(input.UserID) > 512 || len(input.UpstreamCluster) > 1024 || r.URL.RawQuery != "" {
		quotaError(w, 400, "invalid_argument")
		return
	}
	result := q.Decision{Decision: q.Allow}
	service, _, ok := upstreamservice.ParseUpstreamCluster(input.UpstreamCluster, h.domain)
	if !ok {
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
