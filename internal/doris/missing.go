package doris

import (
	"context"
	"fmt"
	"strings"

	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
)

// MissingRows checks persistent keys, so maintenance deduplication survives
// restarts and expired transaction labels. Callers must use immutable facts.
func (s *Store) MissingRows(ctx context.Context, table string, candidates []map[string]any) ([]map[string]any, error) {
	ks, ok := keys[table]
	if !ok {
		return nil, logging.WithCause("doris_table", nil)
	}
	columns := make([]string, len(ks))
	for i, k := range ks {
		// DATE and integer keys have the same text representation regardless of
		// the driver's parseTime setting.
		columns[i] = "CAST(`" + k + "` AS STRING)"
	}
	var missing []map[string]any
	for start := 0; start < len(candidates); start += 128 {
		part := candidates[start:min(start+128, len(candidates))]
		values, identities := make([][]string, len(part)), make([]string, len(part))
		for i, row := range part {
			plain := make([]string, len(ks))
			values[i] = make([]string, len(ks))
			for j, k := range ks {
				v, exists := row[k]
				if !exists || v == nil {
					return nil, logging.WithCause("doris_missing_key", nil)
				}
				plain[j], values[i][j] = fmt.Sprint(v), quote(v)
			}
			identities[i] = events.Tuple(plain)
		}
		rows, err := s.DB.QueryContext(ctx, "SELECT "+strings.Join(columns, ",")+" FROM "+s.Database()+"."+table+" WHERE "+visibilityPredicate(ks, values))
		if err != nil {
			return nil, logging.WithFields("doris_existing_keys", err, "table", table)
		}
		found := map[string]bool{}
		for rows.Next() {
			plain, ptrs := make([]string, len(ks)), make([]any, len(ks))
			for i := range plain {
				ptrs[i] = &plain[i]
			}
			if err = rows.Scan(ptrs...); err != nil {
				break
			}
			found[events.Tuple(plain)] = true
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return nil, logging.WithFields("doris_existing_keys", err, "table", table)
		}
		for i, row := range part {
			if !found[identities[i]] {
				missing = append(missing, row)
				found[identities[i]] = true
			}
		}
	}
	return missing, nil
}
