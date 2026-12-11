package producer

import (
	"context"
	"database/sql"
	"errors"
	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/doris"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"os"
	"strconv"
	"sync"
	"time"
)

type Sink interface{ Emit(*events.Event) }
type Producer struct {
	onDorisConfirmed     func([]*events.Event)
	mu                   sync.Mutex
	c                    *kgo.Client
	pending              map[*kgo.Record]time.Time
	metadataRefreshAfter time.Time
	pendingCount         int
	pendingBytes         int64
	closed               bool
	cfg                  config.Kafka
	mode                 string
	direct               *directWriter
	directResults        chan *directBatch
	directSettled        chan struct{}
	kafkaConfigured      bool
	h                    *health.State
	fatal                func()
	db                   *sql.DB
	lock                 *os.File
	input                chan *kgo.Record
	results              chan delivery
	stop, done           chan struct{}
	diskCount, diskBytes int64
	byTarget             map[string]spoolUsage
	inflightCount        int
	inflightBytes        int64
}

func Options(k config.Kafka) ([]kgo.Opt, error) {
	o := []kgo.Opt{kgo.SeedBrokers(k.Brokers...), kgo.WithHooks(logging.KafkaHooks{})}
	t, err := k.TLS()
	r := &configdiag.Report{}
	r.Merge(err)
	if t != nil {
		o = append(o, kgo.DialTLSConfig(t))
	}
	if k.UsernameEnv != "" {
		u, p := os.Getenv(k.UsernameEnv), os.Getenv(k.PasswordEnv)
		if u == "" {
			r.Merge(configdiag.Environment("kafka_sasl", "kafka.username_env", k.UsernameEnv, "environment_variable_empty", "nonempty SASL username"))
		}
		if p == "" {
			r.Merge(configdiag.Environment("kafka_sasl", "kafka.password_env", k.PasswordEnv, "environment_variable_empty", "nonempty SASL password"))
		}
		o = append(o, kgo.SASL(plain.Auth{User: u, Pass: p}.AsMechanism()))
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	return o, nil
}
func New(ctx context.Context, cfg config.Kafka, h *health.State, fatal func()) (*Producer, error) {
	return newProducer(ctx, config.Config{Kafka: cfg}, h, fatal, nil, nil)
}

func NewObserver(ctx context.Context, cfg config.Config, h *health.State, fatal func(), store *doris.Store, onConfirmed ...func([]*events.Event)) (*Producer, error) {
	var callback func([]*events.Event)
	if len(onConfirmed) > 0 {
		callback = onConfirmed[0]
	}
	return newProducer(ctx, cfg, h, fatal, store, callback)
}

func newProducer(ctx context.Context, cfg config.Config, h *health.State, fatal func(), store *doris.Store, onConfirmed func([]*events.Event)) (*Producer, error) {
	if err := cfg.Kafka.ProducerDefaults(); err != nil {
		return nil, err
	}
	mode := cfg.Observer.OutputMode
	if mode == "" {
		mode = "kafka"
	}
	if mode == "doris" && store == nil {
		return nil, errors.New("Doris output requires a configured store")
	}
	p := &Producer{onDorisConfirmed: onConfirmed, cfg: cfg.Kafka, mode: mode, h: h, fatal: fatal, pending: map[*kgo.Record]time.Time{}}
	if mode == "kafka" || cfg.KafkaEndpoint() == nil {
		c, err := p.client()
		if err != nil {
			if mode == "kafka" {
				return nil, err
			}
			logging.Failure("spool_target_unconfigured", "spool_kafka", err, "target", "kafka")
		} else {
			p.c = c
			p.kafkaConfigured = true
			logging.Info("kafka_producer_configured", "topic", cfg.Kafka.Topic, "broker_count", len(cfg.Kafka.Brokers))
		}
	}
	if err := p.openSpool(); err != nil {
		if p.c != nil {
			p.c.Close()
		}
		return nil, err
	}
	if store != nil {
		p.direct = &directWriter{store: store, limits: cfg.Observer.DorisBatch, validation: config.Consumer{
			AcceptedConfigs: cfg.Observer.AcceptedConfigs, Flags: cfg.Observer.Flags, Details: cfg.Observer.Details,
		}}
		p.directResults = make(chan *directBatch, 1)
		p.directSettled = make(chan struct{})
	}
	go p.run()
	go p.watch(ctx)
	return p, nil
}
func (p *Producer) client() (*kgo.Client, error) {
	o, err := Options(p.cfg)
	if err != nil {
		return nil, err
	}
	o = append(o, kgo.RequiredAcks(kgo.AllISRAcks()), kgo.DisableIdempotentWrite(), kgo.RecordRetries(1), kgo.UnknownTopicRetries(0), kgo.ProducerLinger(time.Duration(p.cfg.ProducerLingerMS)*time.Millisecond), kgo.MaxBufferedRecords(p.cfg.ProducerMaxRecords), kgo.MaxBufferedBytes(p.cfg.ProducerMaxBytes), kgo.ProducerBatchMaxBytes(int32(p.cfg.ProducerBatchBytes)), kgo.RecordDeliveryTimeout(time.Duration(p.cfg.ProducerDeliveryMS)*time.Millisecond), kgo.ProduceRequestTimeout(time.Second), kgo.RequestTimeoutOverhead(time.Second), kgo.DialTimeout(time.Second))
	return kgo.NewClient(o...)
}
func (p *Producer) Emit(e *events.Event) {
	// Claim the record slot before JSON encoding, so a full sink does no work.
	p.mu.Lock()
	if p.closed || p.pendingCount >= p.cfg.ProducerMaxRecords {
		reason := "record_limit"
		if p.closed {
			reason = "producer_closed"
		}
		pending := p.pendingCount
		p.mu.Unlock()
		p.h.Count("producer_dropped")
		logging.Warn("producer_event_dropped", "producer_capacity/records", "reason", reason, "pending_records", pending, "limit", p.cfg.ProducerMaxRecords, "action", "drop_event")
		return
	}
	p.pendingCount++
	p.mu.Unlock()
	b, err := events.Canonical(e)
	if err != nil {
		p.mu.Lock()
		p.pendingCount--
		p.mu.Unlock()
		p.h.Count("producer_dropped")
		logging.Warn("producer_event_rejected", "producer_event", "reason", "invalid_event")
		return
	}
	r := &kgo.Record{Topic: p.cfg.Topic, Key: []byte(e.ObservationID), Value: b}
	p.mu.Lock()
	n := int64(len(r.Key) + len(r.Value))
	if p.closed || p.pendingBytes+n > int64(p.cfg.ProducerMaxBytes) {
		p.pendingCount--
		reason := "byte_limit"
		if p.closed {
			reason = "producer_closed"
		}
		pending := p.pendingBytes
		p.mu.Unlock()
		p.h.Count("producer_dropped")
		logging.Warn("producer_event_dropped", "producer_capacity/bytes", "reason", reason, "pending_bytes", pending, "record_bytes", n, "limit", p.cfg.ProducerMaxBytes, "action", "drop_event")
		return
	}
	p.pendingBytes += n
	p.input <- r
	p.mu.Unlock()
	logging.Recovered("producer_capacity/records", "producer_capacity_recovered", "limit_kind", "records")
	logging.Recovered("producer_capacity/bytes", "producer_capacity_recovered", "limit_kind", "bytes")
}
func (p *Producer) send(c *kgo.Client, row delivery, r *kgo.Record) {
	p.mu.Lock()
	p.pending[r] = time.Now()
	p.mu.Unlock()
	c.TryProduce(context.Background(), r, func(r *kgo.Record, err error) {
		p.mu.Lock()
		delete(p.pending, r)
		refreshMetadata := false
		if err != nil && p.c == c && !errors.Is(err, kgo.ErrMaxBuffered) && time.Now().After(p.metadataRefreshAfter) {
			p.metadataRefreshAfter = time.Now().Add(time.Second)
			refreshMetadata = true
		}
		p.mu.Unlock()
		// Empty topic metadata can survive a total broker outage. Ask for
		// fresh metadata without rebuilding a client serving healthy partitions.
		if refreshMetadata {
			c.ForceMetadataRefresh()
		}
		row.ok = err == nil
		p.results <- row
		if err == nil {
			p.h.Count("producer_success")
			logging.Recovered("producer_delivery/"+strconv.Itoa(int(r.Partition)), "producer_delivery_recovered", "topic", p.cfg.Topic)
			logging.Debug("producer_delivered", "topic", r.Topic, "partition", r.Partition, "offset", r.Offset)
		} else {
			logging.Failure("producer_delivery_failed", "producer_delivery/"+strconv.Itoa(int(r.Partition)), err, "topic", r.Topic, "partition", r.Partition)
			if errors.Is(err, kgo.ErrMaxBuffered) || errors.Is(err, kerr.UnknownTopicOrPartition) {
				p.h.Count("producer_definite_failure")
			} else {
				p.h.Count("producer_uncertain")
			}
			if errors.Is(err, kgo.ErrRecordTimeout) {
				p.h.Count("producer_timeout")
			}
			if errors.Is(err, kerr.UnknownTopicOrPartition) {
				p.h.Count("producer_unknown_topic")
			}
			if errors.Is(err, kgo.ErrMaxBuffered) {
				p.h.Count("producer_buffer_full")
			}
			if errors.Is(err, kerr.NotEnoughReplicas) {
				p.h.Count("producer_insufficient_replicas")
			}
		}
	})
}
func (p *Producer) watch(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var retryAfter time.Time
	for {
		select {
		case <-p.stop:
			return
		case <-ctx.Done():
			p.Close()
			return
		case now := <-tick.C:
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				return
			}
			old := p.c
			if old != nil {
				for _, sent := range p.pending {
					if now.Sub(sent) > time.Duration(p.cfg.ProducerWatchdogMS)*time.Millisecond {
						p.c = nil
						break
					}
				}
			}
			rebuild := p.kafkaConfigured && p.c == nil
			p.mu.Unlock()
			if !rebuild || now.Before(retryAfter) {
				continue
			}
			if old != nil {
				p.h.Count("producer_watchdog")
				logging.Error("producer_watchdog_rebuilding", nil, "pending_age_ms", p.cfg.ProducerWatchdogMS)
				if !p.closeClient(old) {
					return
				}
			}
			c, err := p.client()
			if err != nil {
				logging.Failure("producer_rebuild_failed", "producer_rebuild", err)
				retryAfter = now.Add(time.Second)
				continue
			}
			p.mu.Lock()
			closed := p.closed
			if !closed {
				p.c = c
			}
			p.mu.Unlock()
			if closed {
				p.closeClient(c)
				return
			}
			logging.Info("producer_rebuilt")
		}
	}
}

func (p *Producer) closeClient(c *kgo.Client) bool {
	done := make(chan struct{})
	go func() { c.Close(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(time.Second):
		p.fatal()
		return false
	}
}
func (p *Producer) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.stop)
	c := p.c
	p.c = nil
	p.mu.Unlock()
	select {
	case <-p.done:
	case <-time.After(3 * time.Second):
		p.fatal()
		return
	}
	if c != nil {
		p.closeClient(c)
	}
}
