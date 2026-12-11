package redis

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
)

// PoolUsage describes the selected pool, not requests attributed to a key after
// they have fallen back to the shared pool. Existing leases can outlive a rule.
type PoolUsage struct {
	Active        bool `json:"active"`
	MaxConcurrent *int `json:"max_concurrent"`
	CurrentCount  int  `json:"current_count"`
	Remaining     *int `json:"remaining"`
}

const poolUsageScript = `
local clock = redis.call('TIME')
local now = tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
local fields = redis.call('HGETALL',KEYS[1])
local count = redis.call('ZCOUNT',KEYS[2],'('..string.format('%.0f',now),'+inf')
local minute = math.floor((tonumber(clock[1])+8*3600)%86400/60)
return cjson.encode({fields=fields,current_count=count,minute=minute,shared_exists=redis.call('EXISTS',KEYS[3])})
`

func (c *Client) PoolUsage(ctx context.Context, service string, port int, hash string) (PoolUsage, error) {
	if err := models.ValidateService(service, port); err != nil {
		return PoolUsage{}, err
	}
	if !credentials.ValidAPIKeyHash(hash) {
		return PoolUsage{}, fmt.Errorf("invalid api_key_hash")
	}
	raw, err := c.rdb.Eval(ctx, poolUsageScript, []string{
		c.configKey(service, port, hash),
		c.Key(fmt.Sprintf("service:leases:%s:%d:%s", service, port, hash)),
		c.configKey(service, port, hashAPIKey("")),
	}).Text()
	if err != nil {
		return PoolUsage{}, err
	}
	var snapshot struct {
		Fields       json.RawMessage `json:"fields"`
		Count        int             `json:"current_count"`
		Minute       int             `json:"minute"`
		SharedExists int             `json:"shared_exists"`
	}
	if err := json.Unmarshal([]byte(raw), &snapshot); err != nil {
		return PoolUsage{}, err
	}
	result := PoolUsage{CurrentCount: snapshot.Count}
	var rawFields []string
	if string(snapshot.Fields) != "{}" {
		if err := json.Unmarshal(snapshot.Fields, &rawFields); err != nil {
			return result, err
		}
	}
	if len(rawFields) == 0 {
		return result, nil
	}
	fields := make(map[string]string, len(rawFields)/2)
	for i := 0; i < len(rawFields); i += 2 {
		fields[rawFields[i]] = rawFields[i+1]
	}
	cfg, err := configView(service, port, hash, fields)
	if err != nil {
		return result, err
	}
	if !cfg.Enabled || snapshot.SharedExists == 0 {
		return result, nil
	}
	for _, period := range cfg.Periods {
		active := period.Start == "" && period.End == ""
		if !active {
			// configView has already validated strict HH:mm values.
			from := int(period.Start[0]-'0')*600 + int(period.Start[1]-'0')*60 + int(period.Start[3]-'0')*10 + int(period.Start[4]-'0')
			to := int(period.End[0]-'0')*600 + int(period.End[1]-'0')*60 + int(period.End[3]-'0')*10 + int(period.End[4]-'0')
			active = (from < to && snapshot.Minute >= from && snapshot.Minute < to) || (from > to && (snapshot.Minute >= from || snapshot.Minute < to))
		}
		if active {
			limit := period.MaxConcurrent
			remaining := max(0, limit-snapshot.Count)
			result.Active = true
			result.MaxConcurrent = &limit
			result.Remaining = &remaining
			break
		}
	}
	return result, nil
}
