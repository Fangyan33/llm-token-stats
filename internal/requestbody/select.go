package requestbody

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"github.com/Fangyan33/llm-token-stats/pkg/strictjson"
)

const (
	MaxSelectors  = 64
	MaxValueBytes = 32768
)

type Selector struct {
	Alias string `json:"alias"`
	Path  string `json:"path"`
}

type Selection struct {
	paths strictjson.Paths
	items []item
	limit int
}

type item struct {
	alias string
	node  *strictjson.Paths
}

type Field struct {
	Alias string
	Value string
}

var (
	aliasPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	badEscape    = regexp.MustCompile(`~([^01]|$)`)
	pointerKeys  = strings.NewReplacer("~1", "/", "~0", "~")
)

func Compile(selectors []Selector, limit int) (*Selection, error) {
	const field = "observer.request_body_selectors"
	const code = "config_observer_request_body"
	r := &configdiag.Report{}
	r.Number(int64(limit), 1, MaxValueBytes, code, "observer.request_body_value_max_bytes")
	r.Number(int64(len(selectors)), 0, MaxSelectors, code, field)
	if r.Err() != nil || len(selectors) == 0 {
		return nil, r.Err()
	}
	s := &Selection{limit: limit}
	seen := make(map[string]bool, len(selectors))
	for i, selector := range selectors {
		location := configdiag.Index(field, i)
		r.Check(aliasPattern.MatchString(selector.Alias), code, location+".alias", "invalid_alias", "1–128 ASCII letters, digits, underscores, dots or hyphens")
		r.Check(!seen[selector.Alias], code, location+".alias", "duplicate_alias", "unique alias")
		seen[selector.Alias] = true
		valid := strings.HasPrefix(selector.Path, "/") && len(selector.Path) <= 1024 && strings.Count(selector.Path, "/") <= 64 && !badEscape.MatchString(selector.Path)
		r.Check(valid, code, location+".path", "invalid_pointer", "non-root JSON Pointer, at most 1024 bytes and 64 segments")
		if !valid {
			continue
		}
		node := &s.paths
		for _, segment := range strings.Split(selector.Path[1:], "/") {
			key := pointerKeys.Replace(segment)
			if node.Children == nil {
				node.Children = make(map[string]*strictjson.Paths)
			}
			if node.Children[key] == nil {
				node.Children[key] = &strictjson.Paths{}
			}
			node = node.Children[key]
		}
		node.Selected = true
		s.items = append(s.items, item{alias: selector.Alias, node: node})
	}
	return s, r.Err()
}

func (s *Selection) Analyze(body []byte) (map[string]strictjson.Span, []Field, error) {
	if s == nil {
		fields, err := strictjson.Fields(body, 64, 100000)
		return fields, nil, err
	}
	selected := make(map[*strictjson.Paths]strictjson.Span, len(s.items))
	fields, err := strictjson.FieldsAndPaths(body, 64, 100000, &s.paths, selected)
	if err != nil {
		return nil, nil, err
	}
	var values []Field
	remaining := MaxValueBytes
	for _, item := range s.items {
		span, ok := selected[item.node]
		if !ok {
			continue
		}
		raw := body[span.Start:span.End]
		if string(raw) == "null" {
			continue
		}
		limit := min(remaining, s.limit)
		value := valuePrefix(raw, limit)
		values = append(values, Field{Alias: item.alias, Value: value})
		remaining -= len(value) + len(item.alias)
		// This lower bound keeps the result bounded before the full event is available.
		if remaining <= 0 {
			break
		}
	}
	return fields, values, nil
}

// valuePrefix only receives spans from validated JSON.
func valuePrefix(raw []byte, limit int) string {
	switch raw[0] {
	case '"':
		// A decoded byte takes at most six source bytes. End any artificial
		// prefix after a complete escape (including surrogate pairs) or rune.
		end := 1
		for stop := min(len(raw)-1, 1+6*limit); end < stop; {
			switch raw[end] {
			case '\\':
				switch {
				case raw[end+1] != 'u':
					end += 2
				case raw[end+2] == 'd' || raw[end+2] == 'D':
					if strings.ContainsRune("89aAbB", rune(raw[end+3])) {
						end += 12
					} else {
						end += 6
					}
				default:
					end += 6
				}
			default:
				_, n := utf8.DecodeRune(raw[end:])
				end += n
			}
		}
		quoted := raw
		if end < len(raw)-1 {
			quoted = append(append([]byte(nil), raw[:end]...), '"')
		}
		var value string
		_ = json.Unmarshal(quoted, &value)
		return strings.Clone(utf8Prefix(value, limit))
	case '{', '[':
		compact := make([]byte, 0, min(limit, len(raw)))
		var quoted, escaped bool
		for _, b := range raw {
			if len(compact) == limit {
				break
			}
			if !quoted && (b == ' ' || b == '\n' || b == '\r' || b == '\t') {
				continue
			}
			compact = append(compact, b)
			if escaped {
				escaped = false
			} else if quoted && b == '\\' {
				escaped = true
			} else if b == '"' {
				quoted = !quoted
			}
		}
		for len(compact) > 0 && !utf8.Valid(compact) {
			compact = compact[:len(compact)-1]
		}
		return string(compact)
	default:
		return string(raw[:min(len(raw), limit)])
	}
}

func utf8Prefix(value string, n int) string {
	n = min(n, len(value))
	for n < len(value) && !utf8.RuneStart(value[n]) {
		n--
	}
	return value[:n]
}
