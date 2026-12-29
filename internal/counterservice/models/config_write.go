package models

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"strings"
)

// ConfigWriteRequest treats omitted, null and empty periods alike.
type ConfigWriteRequest struct {
	Service       string   `json:"service"`
	Port          int      `json:"port"`
	APIKeyHash    *string  `json:"api_key_hash"`
	MaxConcurrent *int     `json:"max_concurrent"`
	Periods       []Period `json:"periods"`
	Enabled       *bool    `json:"enabled"`
	Description   *string  `json:"description"`
}

func (r *ConfigWriteRequest) UnmarshalJSON(data []byte) error {
	if err := validateConfigFields(data, "service", "port", "api_key_hash", "max_concurrent", "periods", "enabled", "description"); err != nil {
		return err
	}
	type wire ConfigWriteRequest
	var decoded wire
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*r = ConfigWriteRequest(decoded)
	return nil
}

func validateConfigFields(data []byte, allowed ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	seen := make(map[string]bool, len(fields))
	for name, value := range fields {
		normalized := strings.ToLower(name)
		known := false
		for _, field := range allowed {
			if normalized == field {
				known = true
				break
			}
		}
		if !known || seen[normalized] {
			return fmt.Errorf("unknown field %q", name)
		}
		seen[normalized] = true
		if normalized != "periods" && bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return fmt.Errorf("%s must not be null", name)
		}
	}
	return nil
}

func HashAPIKey(apiKey string) string {
	return credentials.HashAPIKey([]byte(apiKey))
}

// Config validates the entire write before any Redis command can be issued.
func (r *ConfigWriteRequest) Config() (RateLimitConfig, error) {
	if r.Enabled == nil {
		return RateLimitConfig{}, fmt.Errorf("enabled is required and must be a boolean")
	}
	if r.APIKeyHash == nil || !credentials.ValidAPIKeyHash(*r.APIKeyHash) {
		return RateLimitConfig{}, fmt.Errorf("api_key_hash is required and must be 64 lowercase hexadecimal characters")
	}
	if (r.MaxConcurrent != nil) == (len(r.Periods) > 0) {
		return RateLimitConfig{}, fmt.Errorf("provide exactly one of max_concurrent and periods")
	}
	periods := r.Periods
	if r.MaxConcurrent != nil {
		periods = []Period{{MaxConcurrent: *r.MaxConcurrent}}
	}
	cfg := RateLimitConfig{
		Service: r.Service, Port: r.Port, APIKeyHash: *r.APIKeyHash, Periods: periods, Enabled: *r.Enabled,
	}
	if r.Description != nil {
		cfg.Description, cfg.DescriptionSet = *r.Description, true
	}
	err := cfg.Validate()
	return cfg, err
}
