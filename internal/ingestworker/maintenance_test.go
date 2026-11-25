package ingestworker

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/events"
)

type repairStore struct {
	loads           []testLoad
	saved           map[string]bool
	evidence        map[string][]consumer.Evidence
	fail            string
	confirmThenFail bool
}

func repairKey(table string, row map[string]any) string {
	if table == "request_conflict_ids" {
		return table + fmt.Sprint(row["observation_id"])
	}
	return table + events.Tuple([]any{row["stat_date"], row["notification_id"]})
}
func (s *repairStore) MissingRows(ctx context.Context, table string, rows []map[string]any) ([]map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var missing []map[string]any
	for _, row := range rows {
		if !s.saved[repairKey(table, row)] {
			missing = append(missing, row)
		}
	}
	return missing, nil
}
func (s *repairStore) Load(ctx context.Context, table, label string, body []byte, rows []map[string]any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.loads = append(s.loads, testLoad{table, label, string(body), len(rows)})
	if s.saved == nil {
		s.saved = map[string]bool{}
	}
	if s.fail != table || s.confirmThenFail {
		for _, r := range rows {
			s.saved[repairKey(table, r)] = true
		}
	}
	if s.fail == table {
		return errors.New("injected_confirmation_failure")
	}
	return nil
}
func (s *repairStore) Evidence(ctx context.Context, ids []string) ([]consumer.Evidence, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var es []consumer.Evidence
	for _, id := range ids {
		es = append(es, s.evidence[id]...)
	}
	return es, nil
}
func evidenceFixture(n int) ([]string, *repairStore) {
	s := &repairStore{evidence: map[string][]consumer.Evidence{}}
	ids := make([]string, n)
	for i := range ids {
		id := fmt.Sprintf("id-%06d", i)
		ids[i] = id
		s.evidence[id] = []consumer.Evidence{{ID: id, Date: "2026-11-24", Hash: "a"}, {ID: id, Date: "2026-11-24", Hash: "b"}}
	}
	return ids, s
}
func TestRepairDeduplicatesAcrossRestartsAndPagination(t *testing.T) {
	ids, s := evidenceFixture(260)
	w := batchWorker(5000, 4<<20)
	if err := w.repairConflicts(t.Context(), ids, s); err != nil {
		t.Fatal(err)
	}
	if len(s.loads) != 2 || s.loads[0].rows != 260 || s.loads[1].rows != 260 {
		t.Fatalf("query chunks leaked into writes: %+v", s.loads)
	}
	// A new process and reordered input must not rewrite existing facts.
	w = batchWorker(5000, 4<<20)
	for i, j := 0, len(ids)-1; i < j; i, j = i+1, j-1 {
		ids[i], ids[j] = ids[j], ids[i]
	}
	if err := w.repairConflicts(t.Context(), ids, s); err != nil {
		t.Fatal(err)
	}
	if len(s.loads) != 2 {
		t.Fatal("unchanged evidence was rewritten")
	}
	// New evidence on the old date and an extra date need notifications even
	// though the conflict mark already exists.
	id := ids[0]
	s.evidence[id] = append(s.evidence[id], consumer.Evidence{ID: id, Date: "2026-11-24", Hash: "c"}, consumer.Evidence{ID: id, Date: "2026-11-25", Hash: "d"})
	if err := w.repairConflicts(t.Context(), ids, s); err != nil {
		t.Fatal(err)
	}
	if len(s.loads) != 3 || s.loads[2].table != "summary_dirty_notifications" || s.loads[2].rows != 2 {
		t.Fatalf("changed evidence not repaired exactly: %+v", s.loads)
	}
}
func TestRepairResumesAfterMarkAndNotificationFailure(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, confirmed := range []bool{false, true} {
			t.Run(fmt.Sprintf("restart_%v_confirmed_%v", restart, confirmed), func(t *testing.T) {
				ids, s := evidenceFixture(2)
				s.fail = "summary_dirty_notifications"
				s.confirmThenFail = confirmed
				w := batchWorker(5000, 4<<20)
				if err := w.repairConflicts(t.Context(), ids, s); err == nil {
					t.Fatal("injected failure succeeded")
				}
				failed := s.loads[1]
				if restart {
					w = batchWorker(5000, 4<<20)
				}
				s.fail = ""
				if err := w.repairConflicts(t.Context(), ids, s); err != nil {
					t.Fatal(err)
				}
				want := 3
				if restart && confirmed {
					want = 2
				}
				if len(s.loads) != want {
					t.Fatalf("unexpected loads: %+v", s.loads)
				}
				for _, l := range s.loads[2:] {
					if l.table != "summary_dirty_notifications" {
						t.Fatal("repeated successful marks")
					}
				}
				if !restart && s.loads[2] != failed {
					t.Fatal("retry changed frozen body or label")
				}
				if len(s.saved) != 4 {
					t.Fatal("lost repair notification")
				}
			})
		}
	}
}
func TestRepairBoundsAndCancellation(t *testing.T) {
	ids, s := evidenceFixture(6000)
	w := batchWorker(5000, 4<<20)
	if err := w.repairConflicts(t.Context(), ids, s); err != nil {
		t.Fatal(err)
	}
	for _, l := range s.loads {
		if l.rows > maintenanceRows || len(l.body) > maintenanceBytes {
			t.Fatal("unbounded maintenance load")
		}
	}
	if len(s.loads) >= 20 {
		t.Fatalf("failed to combine queries into loads: %d", len(s.loads))
	}
	// Exercise the encoded byte limit independently of the row bound.
	s = &repairStore{}
	w = batchWorker(5000, 4<<20)
	for i := 0; i < 3; i++ {
		if err := w.queueRepair(t.Context(), s, "request_conflict_ids", map[string]any{"observation_id": fmt.Sprint(i), "detected_at": strings.Repeat("x", maintenanceBytes/2)}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.flushRepair(ctx, s); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation ignored", err)
	}
	if w.repairPending == nil {
		t.Fatal("pending data lost on cancellation")
	}
	if err := w.flushRepair(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if len(s.loads) != 3 {
		t.Fatal("byte-limited batches not flushed")
	}
	for _, l := range s.loads {
		if len(l.body) > maintenanceBytes {
			t.Fatal("encoded byte limit exceeded")
		}
	}
}
func TestMaintenanceRetryBackoff(t *testing.T) {
	var r retrySchedule
	now := time.Now()
	var delays []time.Duration
	for i := 0; i < 7; i++ {
		r.failed(now)
		delays = append(delays, r.next.Sub(now))
		if r.due(r.next.Add(-time.Nanosecond)) || !r.due(r.next) {
			t.Fatal("retry deadline incorrect")
		}
		now = r.next
	}
	if !reflect.DeepEqual(delays, []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute, time.Minute, time.Minute}) {
		t.Fatal(delays)
	}
}

func TestSetupBackoffAndRevocation(t *testing.T) {
	w := batchWorker(5000, 4<<20)
	now := time.Now()
	w.now = func() time.Time { return now }
	w.ready[0] = false
	w.setupRetry = map[int32]retrySchedule{0: {next: now.Add(5 * time.Second)}}
	w.setupPending = map[int32]*maintenanceLoad{0: {table: "consumer_partition_origins"}}
	// No Kafka client or DB is attached: before the retry deadline initialize
	// must leave this partition alone and perform no external operations.
	w.initialize(t.Context())
	if w.ready[0] || len(w.setupPending) != 1 {
		t.Fatal("backoff changed pending partition state")
	}
	w.revoke(map[string][]int32{w.Cfg.Kafka.Topic: {0}})
	if len(w.setupPending) != 0 || len(w.setupRetry) != 0 {
		t.Fatal("revocation retained initialization facts or backoff")
	}
	w.assign(map[string][]int32{w.Cfg.Kafka.Topic: {0}})
	if w.ready[0] || !w.setupRetry[0].due(now) {
		t.Fatal("new ownership inherited the old retry deadline")
	}
}
