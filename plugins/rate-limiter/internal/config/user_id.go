package config

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

// UserIDHeaders rejects implicit YAML conversion of non-string entries.
type UserIDHeaders []string

func (h *UserIDHeaders) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.SequenceNode {
		return fmt.Errorf("user_id_header must be a list of strings")
	}
	headers := make(UserIDHeaders, 0, len(node.Content))
	for _, entry := range node.Content {
		if entry.Kind != yaml.ScalarNode || entry.Tag != "!!str" {
			return fmt.Errorf("user_id_header must contain only strings")
		}
		headers = append(headers, entry.Value)
	}
	*h = headers
	return nil
}
