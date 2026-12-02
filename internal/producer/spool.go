package producer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/twmb/franz-go/pkg/kgo"
	"modernc.org/sqlite"
)

var errSpoolFull = errors.New("spool capacity exhausted")

func spoolFailureReason(err error) string {
	var se *sqlite.Error
	if errors.Is(err, errSpoolFull) || errors.Is(err, syscall.ENOSPC) {
		return "capacity"
	}
	if errors.As(err, &se) {
		switch se.Code() & 255 {
		case 13:
			return "disk_full"
		case 11, 26:
			return "database_corrupt"
		case 8:
			return "read_only"
		}
	}
	return "storage_error"
}

type spoolUsage struct{ count, bytes int64 }

type delivery struct {
	id, size int64
	attempts int
	ok       bool
}
type item struct {
	delivery
	record *kgo.Record
}

func (p *Producer) openSpool() (err error) {
	dir, err := filepath.Abs(p.cfg.SpoolDir)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	p.lock, err = os.OpenFile(filepath.Join(dir, "owner.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			if p.db != nil {
				p.db.Close()
			}
			p.lock.Close()
		}
	}()
	if err = syscall.Flock(int(p.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("spool owner: %w", err)
	}
	uri := url.URL{Scheme: "file", Path: filepath.Join(dir, "pending.sqlite"), RawQuery: "_pragma=synchronous(FULL)"}
	p.db, err = sql.Open("sqlite", uri.String())
	if err != nil {
		return err
	}
	p.db.SetMaxOpenConns(1)
	var mode string
	if err = p.db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		return err
	}
	if mode != "wal" {
		return errors.New("SQLite WAL unavailable")
	}
	_, err = p.db.Exec(`CREATE TABLE IF NOT EXISTS pending(id INTEGER PRIMARY KEY AUTOINCREMENT,topic TEXT NOT NULL,k BLOB NOT NULL,v BLOB NOT NULL,size INTEGER NOT NULL,created INTEGER NOT NULL,due INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0);
 CREATE INDEX IF NOT EXISTS pending_due ON pending(due,id);
 CREATE INDEX IF NOT EXISTS pending_created ON pending(created);
 UPDATE pending SET due=0 WHERE due=9223372036854775807`)
	if err != nil {
		return err
	}
	if err = p.migrateSpool(); err != nil {
		return err
	}
	p.byTarget = make(map[string]spoolUsage, 2)
	for _, target := range []string{"kafka", "doris"} {
		var usage spoolUsage
		var largest int64
		if err = p.db.QueryRow("SELECT count(*),coalesce(sum(size),0),coalesce(max(size),0) FROM pending WHERE target=?", target).Scan(&usage.count, &usage.bytes, &largest); err != nil {
			return err
		}
		p.updateSpoolUsage(target, usage.count, usage.bytes)
		if target == "kafka" && p.kafkaConfigured && largest > int64(p.cfg.ProducerMaxBytes) {
			return fmt.Errorf("observer.queue_max_bytes must be at least %d to replay the existing Kafka spool", largest)
		}
	}
	p.input = make(chan *kgo.Record, p.cfg.ProducerMaxRecords)
	p.results = make(chan delivery, p.cfg.ProducerMaxRecords)
	p.stop = make(chan struct{})
	p.done = make(chan struct{})
	return nil
}

func (p *Producer) store(batch []*kgo.Record, size int64) error {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(p.cfg.SpoolDir, &stat); err != nil {
		return err
	}
	reserve := uint64(4 << 20)
	if p.direct != nil {
		reserve += 8 * uint64(max(p.direct.limits.Bytes, p.cfg.ProducerMaxBytes))
	}
	if size > p.cfg.SpoolMaxBytes-p.diskBytes || uint64(size)+reserve > stat.Bavail*uint64(stat.Bsize) {
		return errSpoolFull
	}
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now().UnixMilli()
	for _, r := range batch {
		_, err = tx.Exec("INSERT INTO pending(topic,k,v,size,created,due,target) VALUES(?,?,?,?,?,?,?)", r.Topic, r.Key, r.Value, len(r.Key)+len(r.Value), now, now, p.target())
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p *Producer) flush() {
	var batch []*kgo.Record
	var size int64
	for len(batch) < 256 && len(p.input) > 0 {
		r := <-p.input
		batch = append(batch, r)
		size += int64(len(r.Key) + len(r.Value))
	}
	if len(batch) == 0 {
		return
	}
	err := p.store(batch, size)
	if err == nil {
		p.updateSpoolUsage(p.target(), int64(len(batch)), size)
		logging.Recovered("spool_write", "spool_write_recovered")
	} else {
		logging.Failure("spool_write_failed", "spool_write", err, "reason", spoolFailureReason(err))
	}
	for range batch {
		if err == nil {
			p.h.Count("spool_persisted")
		} else {
			p.h.Count("producer_dropped")
		}
	}
	p.mu.Lock()
	p.pendingCount -= len(batch)
	p.pendingBytes -= size
	p.mu.Unlock()
}

func retryDelay(attempts int) time.Duration {
	delay := time.Second << min(attempts, 6)
	return delay/2 + time.Duration(rand.Int64N(int64(delay)))
}

func (p *Producer) settle(results []delivery) error {
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, r := range results {
		if r.ok {
			_, err = tx.Exec("DELETE FROM pending WHERE id=?", r.id)
		} else {
			due := time.Now().Add(retryDelay(r.attempts)).UnixMilli()
			_, err = tx.Exec("UPDATE pending SET attempts=attempts+1,due=? WHERE id=?", due, r.id)
		}
		if err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	for _, r := range results {
		p.inflightCount--
		p.inflightBytes -= r.size
		if r.ok {
			p.updateSpoolUsage("kafka", -1, -r.size)
			p.h.Count("spool_reclaimed")
			p.h.Count("spool_kafka_reclaimed")
		} else {
			p.h.Count("spool_retry")
			p.h.Count("spool_kafka_retry")
		}
	}
	return nil
}

func (p *Producer) dispatch() error {
	p.mu.Lock()
	c := p.c
	p.mu.Unlock()
	limit := min(256, p.cfg.ProducerMaxRecords-p.inflightCount)
	if c == nil || limit == 0 || p.diskCount <= int64(p.inflightCount) {
		return nil
	}
	available := int64(p.cfg.ProducerMaxBytes) - p.inflightBytes
	rows, err := p.db.Query("SELECT id,size,attempts,topic,k,v FROM pending WHERE target='kafka' AND due<=? ORDER BY due,id LIMIT ?", time.Now().UnixMilli(), limit)
	if err != nil {
		return err
	}
	var items []item
	for rows.Next() {
		r := item{record: &kgo.Record{}}
		if err = rows.Scan(&r.id, &r.size, &r.attempts, &r.record.Topic, &r.record.Key, &r.record.Value); err != nil {
			rows.Close()
			return err
		}
		if r.size > available {
			break
		}
		available -= r.size
		items = append(items, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(items) == 0 {
		return err
	}
	tx, err := p.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, r := range items {
		if _, err = tx.Exec("UPDATE pending SET due=? WHERE id=?", int64(math.MaxInt64), r.id); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	for _, r := range items {
		p.inflightCount++
		p.inflightBytes += r.size
		p.send(c, r.delivery, r.record)
	}
	return nil
}

func (p *Producer) run() {
	defer close(p.done)
	defer p.lock.Close()
	defer p.db.Close()
	if p.direct != nil {
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		go func() { defer close(stopped); p.runDirect(ctx) }()
		defer func() { cancel(); <-stopped }()
	}
	var directResult *directBatch
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var results []delivery
	var nextGauge time.Time
	for {
		select {
		case <-p.stop:
			for len(p.input) > 0 {
				p.flush()
			}
			return
		case <-tick.C:
		}
		p.flush()
		if directResult == nil {
			select {
			case directResult = <-p.directResults:
			default:
			}
		}
		if directResult != nil {
			if err := p.reclaimDirect(directResult); err != nil {
				logging.Failure("spool_settle_failed", "spool_doris_settle", err)
			} else {
				directResult = nil
				select {
				case p.directSettled <- struct{}{}:
				case <-p.stop:
				}
			}
		}
		for len(results) < 256 && len(p.results) > 0 {
			results = append(results, <-p.results)
		}
		if len(results) > 0 {
			if err := p.settle(results); err != nil {
				logging.Failure("spool_settle_failed", "spool_settle", err)
			} else {
				results = results[:0]
			}
		}
		if err := p.dispatch(); err != nil {
			logging.Failure("spool_dispatch_failed", "spool_dispatch", err)
		}
		p.h.Gauge("spool_pending_events", p.diskCount)
		p.h.Gauge("spool_pending_bytes", p.diskBytes)
		p.h.Gauge("producer_pending_events", int64(p.inflightCount))
		p.h.Gauge("producer_pending_bytes", p.inflightBytes)
		if time.Now().Before(nextGauge) {
			continue
		}
		nextGauge = time.Now().Add(time.Second)
		p.publishTargetMetrics()
	}
}

func (p *Producer) target() string {
	if p.mode == "doris" {
		return "doris"
	}
	return "kafka"
}

func (p *Producer) publishTargetMetrics() {
	var oldestAge int64
	for _, target := range []string{"kafka", "doris"} {
		usage := p.byTarget[target]
		var oldest int64
		err := p.db.QueryRow("SELECT coalesce(min(created),0) FROM pending WHERE target=?", target).Scan(&oldest)
		if err != nil {
			continue
		}
		age := int64(0)
		if oldest > 0 {
			age = time.Now().UnixMilli() - oldest
		}
		oldestAge = max(oldestAge, age)
		p.h.Gauge("spool_"+target+"_pending_events", usage.count)
		p.h.Gauge("spool_"+target+"_pending_bytes", usage.bytes)
		p.h.Gauge("spool_"+target+"_oldest_age_ms", age)
		if usage.count > 0 && ((target == "kafka" && !p.kafkaConfigured) || (target == "doris" && p.direct == nil)) {
			logging.Warn("spool_target_unconfigured", "spool_"+target, "target", target, "pending_records", usage.count)
		}
	}
	p.h.Gauge("spool_oldest_age_ms", oldestAge)
}

func (p *Producer) updateSpoolUsage(target string, count, size int64) {
	usage := p.byTarget[target]
	usage.count += count
	usage.bytes += size
	p.byTarget[target] = usage
	p.diskCount += count
	p.diskBytes += size
}
