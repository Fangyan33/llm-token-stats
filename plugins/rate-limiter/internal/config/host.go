package config

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

// HostPatterns rejects YAML's implicit conversion of numbers and booleans to strings.
type HostPatterns []string

func (d *HostPatterns) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.SequenceNode {
		return fmt.Errorf("accepted_request_hosts must be a list of strings")
	}
	patterns := make(HostPatterns, 0, len(node.Content))
	for _, entry := range node.Content {
		if entry.Kind != yaml.ScalarNode || entry.Tag != "!!str" {
			return fmt.Errorf("accepted_request_hosts must contain only strings")
		}
		patterns = append(patterns, entry.Value)
	}
	*d = patterns
	return nil
}
