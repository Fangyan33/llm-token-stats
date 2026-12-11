package handler

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/Fangyan33/llm-token-stats/internal/counterservice/models"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
)

func decodeJSON(r io.Reader, value any) error {
	data, err := io.ReadAll(io.LimitReader(r, 128*1024+1))
	if err != nil {
		return err
	}
	if len(data) > 128*1024 {
		return fmt.Errorf("request body too large")
	}
	return strictjson.Decode(data, value)
}

func validateQuery(r *http.Request, allowed []string) error {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return err
	}
	for name, values := range values {
		known := false
		for _, field := range allowed {
			if name == field {
				known = true
				break
			}
		}
		if !known || len(values) != 1 {
			return fmt.Errorf("unknown or repeated query parameter %q", name)
		}
	}
	return nil
}

func configIdentity(r *http.Request) (string, int, string, error) {
	if err := validateQuery(r, []string{"service", "port", "api_key_hash"}); err != nil {
		return "", 0, "", err
	}
	q := r.URL.Query()
	service := q.Get("service")
	port, err := strconv.Atoi(q.Get("port"))
	if err != nil || strconv.Itoa(port) != q.Get("port") {
		return "", 0, "", fmt.Errorf("port must be an integer between 1 and 65535")
	}
	if err := models.ValidateService(service, port); err != nil {
		return "", 0, "", err
	}
	if !credentials.ValidAPIKeyHash(q.Get("api_key_hash")) {
		return "", 0, "", fmt.Errorf("api_key_hash is required and must be 64 lowercase hexadecimal characters")
	}
	return service, port, q.Get("api_key_hash"), nil
}
