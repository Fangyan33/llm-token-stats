package redis

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	goredis "github.com/redis/go-redis/v9"
)

var (
	ErrSharedConfigRequired = errors.New("配置错误，需要先设置无API Key的共享配置")
	ErrSharedConfigInUse    = errors.New("配置错误，请先删除该服务端口的独立配置")
)

// SetConfig validates the complete rule before replacing its periods in Redis.
func (c *Client) SetConfig(ctx context.Context, cfg models.RateLimitConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	periods, err := encodePeriods(cfg.EffectivePeriods())
	if err != nil {
		return err
	}

	key := c.configKey(cfg.Service, cfg.Port, cfg.APIKeyHash)
	fields := map[string]interface{}{
		"periods":    string(periods),
		"enabled":    strconv.FormatBool(cfg.Enabled),
		"updated_at": time.Now().Unix(),
	}
	if cfg.Description != "" {
		fields["description"] = cfg.Description
	}

	write := func(pipe goredis.Pipeliner) {
		pipe.HSet(ctx, key, fields)
		pipe.HDel(ctx, key, "max_concurrent")
		if cfg.DescriptionSet && cfg.Description == "" {
			pipe.HDel(ctx, key, "description")
		}
	}
	if cfg.APIKeyHash == hashAPIKey("") {
		_, err := c.rdb.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			write(pipe)
			return nil
		})
		return err
	}

	shared := c.configKey(cfg.Service, cfg.Port, hashAPIKey(""))
	children := c.configChildrenKey(cfg.Service, cfg.Port)
	return c.watchConfig(ctx, func(tx *goredis.Tx) error {
		exists, err := tx.Exists(ctx, shared).Result()
		if err != nil {
			return err
		}
		if exists == 0 {
			return ErrSharedConfigRequired
		}
		// Check the target type before executing the transaction. A wrong-type
		// HSET inside MULTI would not roll back the other Redis commands.
		if _, err := tx.HGetAll(ctx, key).Result(); err != nil {
			return err
		}
		kind, err := tx.Type(ctx, children).Result()
		if err != nil {
			return err
		}
		if kind != "none" && kind != "set" {
			return fmt.Errorf("invalid child rule index type")
		}
		_, err = tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			write(pipe)
			pipe.SAdd(ctx, children, cfg.APIKeyHash)
			return nil
		})
		return err
	}, shared, key, children)
}

func (c *Client) configChildrenKey(service string, port int) string {
	return c.Key(fmt.Sprintf("service:config-children:%s:%d", service, port))
}

func (c *Client) watchConfig(ctx context.Context, fn func(*goredis.Tx) error, keys ...string) error {
	for attempt := 0; attempt < 8; attempt++ {
		err := c.rdb.Watch(ctx, fn, keys...)
		if !errors.Is(err, goredis.TxFailedErr) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return goredis.TxFailedErr
}

// GetConfig 获取单个配置
func (c *Client) GetConfig(ctx context.Context, service string, port int, apiKeyHash string) (*models.ConfigView, error) {
	if !credentials.ValidAPIKeyHash(apiKeyHash) {
		return nil, fmt.Errorf("invalid api_key_hash")
	}
	if err := models.ValidateService(service, port); err != nil {
		return nil, err
	}
	key := c.configKey(service, port, apiKeyHash)

	result, err := c.rdb.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if len(result) == 0 {
		return nil, nil // 不存在返回 nil
	}

	return configView(service, port, apiKeyHash, result)
}

func configView(service string, port int, hash string, fields map[string]string) (*models.ConfigView, error) {
	if fields["enabled"] != "true" && fields["enabled"] != "false" {
		return nil, fmt.Errorf("%w: enabled must be true or false", ErrInvalidConfig)
	}
	var periods []models.Period
	if raw, exists := fields["periods"]; exists {
		var err error
		periods, err = decodePeriods(raw)
		if err != nil {
			return nil, err
		}
	} else {
		limit, err := strconv.Atoi(fields["max_concurrent"])
		if err != nil || limit <= 0 || strconv.Itoa(limit) != fields["max_concurrent"] {
			return nil, fmt.Errorf("%w: max_concurrent must be a positive integer", ErrInvalidConfig)
		}
		periods = []models.Period{{MaxConcurrent: limit}}
	}
	updatedAt, _ := strconv.ParseInt(fields["updated_at"], 10, 64)
	return &models.ConfigView{
		Service: service, Port: port, APIKeyHash: hash, Periods: periods,
		Enabled: fields["enabled"] == "true", Description: fields["description"], UpdatedAt: updatedAt,
	}, nil
}

// DeleteConfig 删除指定配置
func (c *Client) DeleteConfig(ctx context.Context, service string, port int, apiKeyHash string) error {
	if !credentials.ValidAPIKeyHash(apiKeyHash) {
		return fmt.Errorf("invalid api_key_hash")
	}
	if err := models.ValidateService(service, port); err != nil {
		return err
	}
	key := c.configKey(service, port, apiKeyHash)
	if apiKeyHash != hashAPIKey("") {
		_, err := c.rdb.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Del(ctx, key)
			pipe.SRem(ctx, c.configChildrenKey(service, port), apiKeyHash)
			return nil
		})
		return err
	}

	children := c.configChildrenKey(service, port)
	return c.watchConfig(ctx, func(tx *goredis.Tx) error {
		// Scan also catches rules written before the shared-rule prerequisite.
		// Any concurrent independent creation changes children and invalidates EXEC.
		pattern := redisGlobLiteral(c.configKey(service, port, "")) + "*"
		iter := tx.Scan(ctx, 0, pattern, 100).Iterator()
		for iter.Next(ctx) {
			if iter.Val() != key {
				return ErrSharedConfigInUse
			}
		}
		if err := iter.Err(); err != nil {
			return err
		}
		_, err := tx.TxPipelined(ctx, func(pipe goredis.Pipeliner) error {
			pipe.Del(ctx, key, children)
			return nil
		})
		return err
	}, key, children)
}

var globEscaper = strings.NewReplacer("\\", "\\\\", "*", "\\*", "?", "\\?", "[", "\\[", "]", "\\]")

func redisGlobLiteral(value string) string {
	return globEscaper.Replace(value)
}

type ConfigListResult struct {
	Cursor  string              `json:"cursor"`
	Configs []models.ConfigView `json:"configs"`
}

// Redis Lua numbers use doubles. Keep the limit as decimal text in storage
// and in Lua replies so Go can round-trip every supported integer exactly.
type storedPeriod struct {
	Start string `json:"start,omitempty"`
	End   string `json:"end,omitempty"`
	Limit string `json:"max_concurrent"`
}

func encodePeriods(periods []models.Period) ([]byte, error) {
	stored := make([]storedPeriod, 0, len(periods))
	for _, period := range periods {
		stored = append(stored, storedPeriod{period.Start, period.End, strconv.Itoa(period.MaxConcurrent)})
	}
	return json.Marshal(stored)
}

func decodePeriods(raw string) ([]models.Period, error) {
	var stored []map[string]string
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		return nil, fmt.Errorf("%w: malformed periods", ErrInvalidConfig)
	}
	periods := make([]models.Period, 0, len(stored))
	for _, fields := range stored {
		rawLimit := fields["max_concurrent"]
		limit, err := strconv.Atoi(rawLimit)
		if err != nil || strconv.Itoa(limit) != rawLimit {
			return nil, fmt.Errorf("%w: invalid period limit", ErrInvalidConfig)
		}
		start, hasStart := fields["start"]
		end, hasEnd := fields["end"]
		if hasStart || hasEnd {
			if len(fields) != 3 || start == "" || end == "" {
				return nil, fmt.Errorf("%w: invalid period times", ErrInvalidConfig)
			}
		} else if len(fields) != 1 {
			return nil, fmt.Errorf("%w: invalid period field", ErrInvalidConfig)
		}
		periods = append(periods, models.Period{Start: start, End: end, MaxConcurrent: limit})
	}
	if err := models.ValidatePeriods(periods); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	return periods, nil
}

// ListConfigs 批量查询配置（使用 Lua 脚本分页）。
func (c *Client) ListConfigs(ctx context.Context, pattern string, cursor uint64, count int64) (*ConfigListResult, error) {
	if count <= 0 {
		count = 100
	}

	result, err := c.rdb.Eval(ctx, GetListConfigsScript(), []string{pattern}, cursor, count).Result()
	if err != nil {
		return nil, err
	}

	jsonStr, ok := result.(string)
	if !ok {
		return nil, fmt.Errorf("list_configs script returned non-string")
	}

	var raw struct {
		Cursor  string          `json:"cursor"`
		Configs json.RawMessage `json:"configs"`
	}
	if err := json.Unmarshal([]byte(jsonStr), &raw); err != nil {
		return nil, err
	}

	var page []map[string]string
	// Redis cjson 将空 Lua table 编码为 {}，对外仍返回空数组并保留 cursor。
	if !bytes.Equal(bytes.TrimSpace(raw.Configs), []byte("{}")) {
		if err := json.Unmarshal(raw.Configs, &page); err != nil {
			return nil, err
		}
	}
	configs := make([]models.ConfigView, 0, len(page))
	for _, item := range page {
		key := item["key"]
		service, port, hash, err := c.parseConfigKey(key)
		if err != nil {
			return nil, err
		}
		view, err := configView(service, port, hash, item)
		if err != nil {
			return nil, err
		}
		configs = append(configs, *view)
	}

	return &ConfigListResult{
		Cursor:  raw.Cursor,
		Configs: configs,
	}, nil
}

func (c *Client) parseConfigKey(key string) (string, int, string, error) {
	identity := strings.TrimPrefix(key, c.Key("service:config:"))
	parts := strings.Split(identity, ":")
	malformed := fmt.Errorf("%w: malformed config key", ErrInvalidConfig)
	if identity == key || len(parts) != 3 {
		return "", 0, "", malformed
	}
	port, err := strconv.Atoi(parts[1])
	digest, hashErr := hex.DecodeString(parts[2])
	if hashErr != nil || len(digest) != 32 || strings.ToLower(parts[2]) != parts[2] {
		return parts[0], port, "", malformed
	}
	if err != nil || strconv.Itoa(port) != parts[1] || models.ValidateService(parts[0], port) != nil {
		return parts[0], port, parts[2], malformed
	}
	return parts[0], port, parts[2], nil
}
