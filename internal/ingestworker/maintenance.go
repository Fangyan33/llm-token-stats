package ingestworker

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
)

const maintenanceRows = 5000
const maintenanceBytes = 1 << 20

type maintenanceStore interface {
	consumer.Store
	MissingRows(context.Context, string, []map[string]any) ([]map[string]any, error)
}

type retrySchedule struct {
	delay time.Duration
	next  time.Time
}

func (r *retrySchedule) failed(now time.Time) {
	r.delay = min(max(5*time.Second, r.delay*2), time.Minute)
	r.next = now.Add(r.delay)
}

func (r retrySchedule) due(now time.Time) bool { return !now.Before(r.next) }

// A failed load keeps its exact body, timestamp and label until confirmation.
type maintenanceLoad struct {
	table    string
	rows     []map[string]any
	bytes    int
	body     []byte
	label    string
	prepared bool
}

func (b *maintenanceLoad) flush(ctx context.Context, store maintenanceStore) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !b.prepared {
		missing, err := store.MissingRows(ctx, b.table, b.rows)
		if err != nil {
			return err
		}
		b.rows = missing
		b.body = consumer.EncodeRows(missing)
		b.label = "maintenance_" + b.table + "_" + events.Hash(b.body)
		b.prepared = true
	}
	if len(b.rows) > 0 {
		if err := store.Load(ctx, b.table, b.label, b.body, b.rows); err != nil {
			return err
		}
	}
	b.rows, b.body = nil, nil
	return nil
}

type repairBatch struct {
	marks maintenanceLoad
	notes maintenanceLoad
}

func (w *Worker) flushRepair(ctx context.Context, store maintenanceStore) error {
	if w.repairPending == nil {
		return nil
	}
	// A mark already present is not proof that its notification was saved.
	for _, b := range []*maintenanceLoad{&w.repairPending.marks, &w.repairPending.notes} {
		if err := b.flush(ctx, store); err != nil {
			return err
		}
	}
	w.repairPending = nil
	return nil
}

func (w *Worker) queueRepair(ctx context.Context, store maintenanceStore, table string, row map[string]any) error {
	encoded, err := json.Marshal(row)
	if err != nil {
		return err
	}
	n := len(encoded) + 1
	if n > maintenanceBytes {
		return logging.WithCause("maintenance_row_limit", nil)
	}
	for {
		if w.repairPending == nil {
			w.repairPending = &repairBatch{marks: maintenanceLoad{table: "request_conflict_ids"}, notes: maintenanceLoad{table: "summary_dirty_notifications"}}
		}
		b := &w.repairPending.marks
		if table == "summary_dirty_notifications" {
			b = &w.repairPending.notes
		}
		if len(b.rows) < maintenanceRows && b.bytes+n <= maintenanceBytes {
			b.rows = append(b.rows, row)
			b.bytes += n
			return nil
		}
		if err := w.flushRepair(ctx, store); err != nil {
			return err
		}
	}
}

func (w *Worker) repairConflicts(ctx context.Context, ids []string, store maintenanceStore) error {
	if err := w.flushRepair(ctx, store); err != nil {
		return err
	}
	sort.Strings(ids)
	for i := 0; i < len(ids); i += 128 {
		part := ids[i:min(i+128, len(ids))]
		es, err := store.Evidence(ctx, part)
		if err != nil {
			return err
		}
		byID := map[string]map[string][]string{}
		for _, e := range es {
			if byID[e.ID] == nil {
				byID[e.ID] = map[string][]string{}
			}
			byID[e.ID][e.Date] = append(byID[e.ID][e.Date], events.Tuple([]any{e.ID, e.Hash}))
		}
		for _, id := range part {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := w.queueRepair(ctx, store, "request_conflict_ids", map[string]any{"observation_id": id, "detected_at": consumer.Stamp(w.clockNow())}); err != nil {
				return err
			}
			dates := make([]string, 0, len(byID[id]))
			for d := range byID[id] {
				dates = append(dates, d)
			}
			sort.Strings(dates)
			for _, d := range dates {
				hs := byID[id][d]
				sort.Strings(hs)
				hash := events.Tuple(hs)
				// Identity depends on one observation's evidence, never on query
				// pagination, other conflicts, wall clock or write batch size.
				row := map[string]any{"stat_date": d, "notification_id": events.Tuple([]any{1, d, "REPAIR", hash}), "reason": "REPAIR", "source_id": "conflict_audit_v1", "evidence_hash": hash, "created_at": consumer.Stamp(w.clockNow())}
				if err := w.queueRepair(ctx, store, "summary_dirty_notifications", row); err != nil {
					return err
				}
			}
		}
	}
	return w.flushRepair(ctx, store)
}

func (w *Worker) saveSetupFact(ctx context.Context, p int32, table, id string, row map[string]any) error {
	w.mu.Lock()
	if w.setupPending == nil {
		w.setupPending = map[int32]*maintenanceLoad{}
	}
	b := w.setupPending[p]
	if b == nil || b.table != table || b.rows[0][id] != row[id] {
		b = &maintenanceLoad{table: table, rows: []map[string]any{row}}
		w.setupPending[p] = b
	}
	w.mu.Unlock()
	if err := b.flush(ctx, w.Store); err != nil {
		return err
	}
	w.mu.Lock()
	if w.setupPending[p] == b {
		delete(w.setupPending, p)
	}
	w.mu.Unlock()
	return nil
}
