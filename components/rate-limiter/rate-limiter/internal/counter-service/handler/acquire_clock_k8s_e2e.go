//go:build k8s_e2e_clock

package handler

import (
	"os"
	"strconv"
	"strings"
	"time"
)

func init() {
	acquireTime = func() time.Time {
		data, err := os.ReadFile("/run/rate-limiter-e2e/epoch")
		if err == nil {
			epoch, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
			if err == nil {
				return time.Unix(epoch, 0)
			}
		}
		return time.Now()
	}
}
