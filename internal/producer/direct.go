package producer

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/consumer"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
)

type directStore interface {
	consumer.Store
	ObserverConfirmed(context.Context, *consumer.Batch) (bool, error)
}

type directWriter struct {
	store      directStore
	limits     config.BatchLimits
	validation config.Consumer
}

type directBatch struct {
	Batch *consumer.Batch
	Count int
	Bytes int64
}

func (p *Producer) migrateSpool() error {
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var targetColumn int
	if err = tx.QueryRow("SELECT count(*) FROM pragma_table_info('pending') WHERE name='target'").Scan(&targetColumn); err != nil {
		return err
	}
	if targetColumn == 0 {
		if _, err = tx.Exec("ALTER TABLE pending ADD COLUMN target TEXT NOT NULL DEFAULT 'kafka'"); err != nil {
			return err
		}
	}
	_, err = tx.Exec(`CREATE INDEX IF NOT EXISTS pending_target_due ON pending(target,due,id);
 CREATE INDEX IF NOT EXISTS pending_target_id ON pending(target,id);
 CREATE INDEX IF NOT EXISTS pending_target_created ON pending(target,created);
 CREATE TABLE IF NOT EXISTS spool_source (slot INTEGER PRIMARY KEY CHECK(slot=1), source_id TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS direct_batch (slot INTEGER PRIMARY KEY CHECK(slot=1), frozen BLOB NOT NULL);`)
	if err != nil {
		return err
	}
	var source [16]byte
	if _, err = rand.Read(source[:]); err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT OR IGNORE INTO spool_source(slot,source_id) VALUES(1,?)", hex.EncodeToString(source[:])); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Producer) nextDirect(ctx context.Context, now time.Time) (*directBatch, error) {
	var frozen []byte
	err := p.db.QueryRowContext(ctx, "SELECT frozen FROM direct_batch WHERE slot=1").Scan(&frozen)
	if err == nil {
		decoder := json.NewDecoder(bytes.NewReader(frozen))
		decoder.UseNumber()
		var result directBatch
		return &result, decoder.Decode(&result)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	limits := p.direct.limits
	// Read sizes first so an incomplete batch does not repeatedly copy payloads.
	rows, err := p.db.QueryContext(ctx, "SELECT id,size,created FROM pending WHERE target='doris' ORDER BY id LIMIT ?", limits.Rows)
	if err != nil {
		return nil, err
	}
	var first, last, oldest, size int64
	count := 0
	full := false
	for rows.Next() {
		var id, n, created int64
		if err = rows.Scan(&id, &n, &created); err != nil {
			rows.Close()
			return nil, err
		}
		if count > 0 && size+n > int64(limits.Bytes) {
			full = true
			break
		}
		if count == 0 {
			first, oldest = id, created
		}
		last = id
		count++
		size += n
		if size >= int64(limits.Bytes) {
			full = true
			break
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil || count == 0 {
		return nil, err
	}
	if !limits.Ready(count, size, full, now.Sub(time.UnixMilli(oldest))) {
		return nil, nil
	}

	var source string
	if err = p.db.QueryRowContext(ctx, "SELECT source_id FROM spool_source WHERE slot=1").Scan(&source); err != nil {
		return nil, err
	}
	rows, err = p.db.QueryContext(ctx, "SELECT id,k,v,created FROM pending WHERE target='doris' AND id BETWEEN ? AND ? ORDER BY id", first, last)
	if err != nil {
		return nil, err
	}
	records := make([]consumer.IngestRecord, 0, count)
	for rows.Next() {
		var record consumer.IngestRecord
		var created int64
		if err = rows.Scan(&record.ID, &record.Key, &record.Value, &created); err != nil {
			rows.Close()
			return nil, err
		}
		record.At = time.UnixMilli(created)
		records = append(records, record)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(records) != count {
		return nil, errors.New("Doris batch membership changed during freeze")
	}
	validation := p.direct.validation
	// Accept one already-durable oversized record on its own after a limit reduction.
	validation.Bytes = max(limits.Bytes, int(size))
	batch, err := consumer.FreezeIngest(ctx, records, source, validation, now)
	if err != nil {
		return nil, err
	}
	// The canonical rows are enough to reconstruct the original Stream Load body.
	batch.Loads = nil
	result := &directBatch{Batch: batch, Count: count, Bytes: size}
	frozen, err = json.Marshal(result)
	if err != nil {
		return nil, err
	}
	if _, err = p.db.ExecContext(ctx, "INSERT INTO direct_batch(slot,frozen) VALUES(1,?)", frozen); err != nil {
		return nil, err
	}
	return result, nil
}

func (p *Producer) runDirect(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var retryAfter time.Time
	attempts := 0
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			if now.Before(retryAfter) {
				continue
			}
		}
		started := time.Now()
		work, cancel := context.WithTimeout(ctx, 300*time.Second)
		batch, err := p.nextDirect(work, started)
		if err == nil && batch != nil {
			var confirmed bool
			confirmed, err = p.direct.store.ObserverConfirmed(work, batch.Batch)
			if err == nil && !confirmed {
				processor := consumer.Processor{Store: p.direct.store, Owns: func() bool { return work.Err() == nil }}
				err = processor.Process(work, batch.Batch)
			}
		}
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			p.h.Count("spool_doris_retry")
			logging.Failure("observer_doris_batch_failed", "spool_doris", err)
			retryAfter = time.Now().Add(retryDelay(attempts))
			attempts = min(attempts+1, 6)
			continue
		}
		if batch == nil {
			continue
		}
		if p.onDorisConfirmed != nil {
			p.onDorisConfirmed(batch.Batch.Events)
		}
		attempts = 0
		logging.Recovered("spool_doris", "observer_doris_batch_recovered")
		p.h.Gauge("observer_doris_batch_rows", int64(batch.Count))
		p.h.Gauge("observer_doris_batch_bytes", batch.Bytes)
		p.h.Gauge("observer_doris_batch_duration_ms", time.Since(started).Milliseconds())
		p.h.Gauge("observer_doris_last_success_unix", time.Now().Unix())
		select {
		case <-ctx.Done():
			return
		case p.directResults <- batch:
		}
		select {
		case <-ctx.Done():
			return
		case <-p.directSettled:
		}
	}
}

func (p *Producer) reclaimDirect(result *directBatch) error {
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("DELETE FROM pending WHERE target='doris' AND id BETWEEN ? AND ?", result.Batch.First, result.Batch.Last); err != nil {
		return err
	}
	if _, err = tx.Exec("DELETE FROM direct_batch WHERE slot=1"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	p.updateSpoolUsage("doris", -int64(result.Count), -result.Bytes)
	for range result.Count {
		p.h.Count("spool_reclaimed")
		p.h.Count("spool_doris_reclaimed")
	}
	return nil
}
