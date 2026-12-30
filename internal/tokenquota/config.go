package tokenquota

import (
	"os"

	"github.com/redis/go-redis/v9"
)

func OpenFromEnv() (*Store, func()) {
	addr := os.Getenv("TOKEN_QUOTA_REDIS_ADDR")
	if addr == "" {
		return nil, func() {}
	}
	prefix := os.Getenv("REDIS_KEY_PREFIX")
	if prefix == "" {
		prefix = "rl:"
	}
	client := redis.NewClient(&redis.Options{
		Addr:                  addr,
		Username:              os.Getenv("REDIS_USERNAME"),
		Password:              os.Getenv("REDIS_PASSWORD"),
		ContextTimeoutEnabled: true,
		MaxRetries:            -1,
	})
	return NewStore(client, prefix), func() { _ = client.Close() }
}
