package main

import (
	"encoding/json"
	"strings"
	"unicode/utf8"

	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"github.com/Fangyan33/llm-token-stats/pkg/requestid"
	"github.com/Fangyan33/llm-token-stats/pkg/requestmeta"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
	"github.com/Fangyan33/llm-token-stats/pkg/wasmconfig"
)

// Invalid telemetry configuration must not disable authentication.
type optionalCluster string

func (c *optionalCluster) UnmarshalJSON(b []byte) error {
	var name string
	if json.Unmarshal(b, &name) == nil {
		*c = optionalCluster(name)
	}
	return nil
}

type config struct {
	RejectionCluster     optionalCluster `json:"rejection_observer_cluster"`
	Istio                bool            `json:"istio"`
	Enabled              bool            `json:"enabled"`
	Cluster              string          `json:"auth_service_cluster"`
	Authority            string          `json:"authority"`
	Timeout              uint32          `json:"timeout_ms"`
	Keys                 []string        `json:"api_key_header"`
	Users                []string        `json:"user_id_header"`
	PriorityQueueEnabled bool            `json:"priority_queue_enabled"`
	Level                string          `json:"log_level"`
}

func parseConfig(raw []byte) (config, bool) {
	c := config{Timeout: 100, Level: "info"}
	data, err := wasmconfig.ConfigurationJSON(raw)
	if err != nil || json.Unmarshal(data, &c) != nil || c.Cluster == "" || c.Timeout == 0 || c.Timeout > 60000 || len(c.Keys) == 0 {
		return config{}, false
	}
	if c.Authority == "" {
		c.Authority = c.Cluster
	}
	if c.Keys, err = requestid.NormalizeHeaders(c.Keys); err != nil {
		return config{}, false
	}
	if c.Users, err = requestmeta.Normalize(c.Users, requestmeta.MaxHeaders); err != nil {
		return config{}, false
	}
	for _, k := range c.Keys {
		for _, u := range c.Users {
			if u == k {
				return config{}, false
			}
		}
	}
	switch c.Level {
	case "debug", "info", "warn", "error":
	default:
		return config{}, false
	}
	return c, true
}

type request struct {
	Service string `json:"service"`
	Hash    string `json:"api_key_hash,omitempty"`
	User    string `json:"user_id,omitempty"`
	Method  string `json:"method"`
	Path    string `json:"path"`
}

func buildRequest(service string, c config, headers [][2]string) (request, bool) {
	r := request{Service: service, User: requestmeta.UserID(headers, c.Users)}
	for _, p := range headers {
		switch p[0] {
		case ":method":
			r.Method = p[1]
		case ":path":
			r.Path, _, _ = strings.Cut(p[1], "?")
		}
	}
	if r.Method == "" || r.Path == "" || !utf8.ValidString(r.Path) {
		return request{}, false
	}
	// Reject duplicate candidates even if one value is empty.
	key := credentials.FromHeaders(c.Keys, func(name string) ([]byte, error) {
		found := false
		var value string
		for _, p := range headers {
			if strings.EqualFold(p[0], name) {
				if found {
					return nil, nil
				}
				found = true
				value = p[1]
			}
		}
		return []byte(value), nil
	})
	if key != nil {
		r.Hash = credentials.HashAPIKey(key)
		clear(key)
	}
	return r, true
}

type denial struct {
	status  uint32
	message string
}

var denials = map[string]denial{
	"missing_api_key":     {401, "API key is required."},
	"invalid_api_key":     {401, "Invalid API key."},
	"service_not_allowed": {403, "Access to this service is denied."},
	"missing_user_id":     {403, "User ID is required."},
	"user_not_allowed":    {403, "Access for this user is denied."},
}

func (d denial) body(reason string) []byte {
	kind := "permission_denied"
	if d.status == 401 {
		kind = "authentication_error"
	}
	// Both strings come exclusively from the local denial table.
	return []byte(`{"error":{"message":"` + d.message + `","type":"` + kind + `","code":"` + reason + `"}}`)
}

type decision struct {
	allowed                  bool
	reason, tier             string
	customerID, customerName string
}

// Read only exact field names. Duplicate keys and malformed Unicode must
// invalidate the entire response before considering a local rejection.
func parseDecision(data []byte) (decision, bool) {
	fields, err := strictjson.Fields(data, 2, 8)
	if err != nil {
		return decision{}, false
	}
	var d decision
	for name, span := range fields {
		raw := data[span.Start:span.End]
		switch name {
		case "allowed":
			switch string(raw) {
			case "true":
				d.allowed = true
			case "false":
			default:
				return decision{}, false
			}
		case "customer_id", "customer_name":
			var value string
			if json.Unmarshal(raw, &value) == nil && strings.TrimSpace(value) != "" {
				if name == "customer_id" && len(value) <= 128 {
					d.customerID = value
				}
				if name == "customer_name" && len(value) <= 512 {
					d.customerName = value
				}
			}
		case "reason", "inference_tier":
			var value string
			if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &value) != nil {
				return decision{}, false
			}
			if name == "reason" {
				d.reason = value
			} else {
				d.tier = value
			}
		default:
			return decision{}, false
		}
	}
	_, present := fields["allowed"]
	_, known := denials[d.reason]
	if !present || d.reason == "" {
		return decision{}, false
	}
	if d.allowed {
		return d, !known
	}
	return d, known
}
