package redis

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// AuditConfigs inspects stored rules in bounded pages. A failed Redis operation
// interrupts the scan so the caller can retry. Invalid rules are reported individually.
func (c *Client) AuditConfigs(ctx context.Context, warn func(service string, port int, hash string, err error)) error {
	var cursor uint64
	for {
		pageCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		next, err := c.auditConfigPage(pageCtx, cursor, warn)
		cancel()
		if err != nil || next == 0 {
			return err
		}
		cursor = next
	}
}

func (c *Client) auditConfigPage(ctx context.Context, cursor uint64, warn func(string, int, string, error)) (uint64, error) {
	keys, next, err := c.rdb.Scan(ctx, cursor, redisGlobLiteral(c.Key("service:config:"))+"*", 100).Result()
	if err != nil {
		return 0, err
	}
	for _, key := range keys {
		service, port, hash, err := c.parseConfigKey(key)
		if err != nil {
			warn(service, port, hash, err)
			continue
		}
		err = c.auditRule(ctx, key, service, port, hash)
		if errors.Is(err, ErrInvalidConfig) || errors.Is(err, ErrSharedConfigRequired) {
			warn(service, port, hash, err)
		} else if err != nil {
			return 0, err
		}
	}
	return next, nil
}

func (c *Client) auditRule(ctx context.Context, key, service string, port int, hash string) error {
	keyType, err := c.rdb.Type(ctx, key).Result()
	if err != nil || keyType == "none" {
		return err
	}
	if keyType != "hash" {
		return fmt.Errorf("%w: expected a Redis hash", ErrInvalidConfig)
	}
	fields, err := c.rdb.HGetAll(ctx, key).Result()
	if err != nil || len(fields) == 0 {
		return err
	}
	if _, err := configView(service, port, hash, fields); err != nil {
		return err
	}
	sharedHash := hashAPIKey("")
	if hash == sharedHash {
		return nil
	}
	exists, err := c.rdb.Exists(ctx, c.configKey(service, port, sharedHash)).Result()
	if err != nil {
		return err
	}
	if exists == 0 {
		return ErrSharedConfigRequired
	}
	return nil
}
