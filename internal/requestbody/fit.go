package requestbody

import (
	"encoding/json"
	"strings"
)

// Fit includes the exact Go JSON escape and delimiter costs in the event budget.
func Fit(fields []Field, budget int) map[string]string {
	budget -= len(`,"request_body":{}`)
	var result map[string]string
	for _, field := range fields {
		key, _ := json.Marshal(field.Alias)
		cost := len(key) + 1 // colon
		if len(result) > 0 {
			cost++ // comma
		}
		room := budget - cost
		if room < 2 { // quotes around the empty string
			break
		}
		value := field.Value
		encoded, _ := json.Marshal(value)
		truncated := len(encoded) > room
		if truncated {
			lo, hi := 0, len(value)
			for lo < hi {
				mid := lo + (hi-lo+1)/2
				prefix, _ := json.Marshal(utf8Prefix(value, mid))
				if len(prefix) <= room {
					lo = mid
				} else {
					hi = mid - 1
				}
			}
			value = strings.Clone(utf8Prefix(value, lo))
		}
		if result == nil {
			result = make(map[string]string)
		}
		result[field.Alias] = value
		budget = room - len(encoded)
		if truncated {
			break
		}
	}
	return result
}
