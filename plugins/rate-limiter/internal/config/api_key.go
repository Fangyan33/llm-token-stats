package config

import (
	"fmt"
	"gopkg.in/yaml.v3"
)

// APIKeyHeaders rejects implicit YAML conversion of non-string entries.
type APIKeyHeaders []string

func (h *APIKeyHeaders) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.SequenceNode {
		return fmt.Errorf("api_key_header must be a list of strings")
	}
	headers := make(APIKeyHeaders, 0, len(node.Content))
	for _, entry := range node.Content {
		if entry.Kind != yaml.ScalarNode || entry.Tag != "!!str" {
			return fmt.Errorf("api_key_header must contain only strings")
		}
		headers = append(headers, entry.Value)
	}
	*h = headers
	return nil
}
