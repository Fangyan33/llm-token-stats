package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/internal/logging"
	"github.com/Fangyan33/llm-token-stats/pkg/statwindow"
	"github.com/twmb/franz-go/pkg/kgo"
	"sort"
	"time"
)

var ErrPause = logging.WithCause("partition_paused", nil)

type Batch struct {
	Source        string
	Topic         string
	Partition     int32
	First, Last   int64
	ID            string
	At            string
	Raw, Rejected []map[string]any
	Events        []*events.Event
	Records       []*kgo.Record `json:"-"`
	Dates         map[string][]string
	Loads         map[string][]byte
}

func date(ms int64) string     { return statwindow.Date(time.UnixMilli(ms)) }
func Stamp(t time.Time) string { return statwindow.Stamp(t) }
func Freeze(rs []*kgo.Record, c config.Consumer, now time.Time) (*Batch, error) {
	return FreezeContext(context.Background(), rs, c, now)
}

// FreezeContext includes decoding and encoding in the worker's processing budget.
func FreezeContext(ctx context.Context, rs []*kgo.Record, c config.Consumer, now time.Time) (*Batch, error) {
	records := make([]IngestRecord, len(rs))
	for i, r := range rs {
		records[i] = IngestRecord{ID: r.Offset, Topic: r.Topic, Partition: r.Partition, At: r.Timestamp, Key: r.Key, Value: r.Value}
	}
	b, err := FreezeIngest(ctx, records, "", c, now)
	if err == nil {
		b.Records = rs
	}
	return b, err
}

type IngestRecord struct {
	ID         int64
	Topic      string
	Partition  int32
	At         time.Time
	Key, Value []byte
}

// FreezeIngest turns immutable source records into the common Doris batch.
func FreezeIngest(ctx context.Context, rs []IngestRecord, source string, c config.Consumer, now time.Time) (*Batch, error) {
	if len(rs) == 0 {
		return nil, ErrPause
	}
	b := &Batch{Source: source, Topic: rs[0].Topic, Partition: rs[0].Partition, First: rs[0].ID, Last: rs[len(rs)-1].ID, At: Stamp(now), Dates: map[string][]string{}, Loads: map[string][]byte{}}
	evidence := []any{}
	bytes := 0
	prev := int64(-1)
	for _, r := range rs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		bytes += len(r.Value) + len(r.Key)
		if r.Topic != b.Topic || r.Partition != b.Partition || r.ID <= prev || r.ID < 0 || bytes > c.Bytes {
			return nil, ErrPause
		}
		prev = r.ID
		e, err := events.Decode(r.Value, r.Key, now)
		reason := "accepted"
		if err != nil {
			reason = err.Error()
			if reason == "unknown_schema" {
				if source != "" {
					return nil, logging.WithCause("unknown_schema", nil)
				}
				return nil, ErrPause
			}
		} else if !events.Has(c.AcceptedConfigs, e.ConfigVersion) || e.ResponseFlags != nil && !events.Has(c.Flags, *e.ResponseFlags) || e.ResponseCodeDetails != nil && !events.Has(c.Details, *e.ResponseCodeDetails) {
			reason = "event_registration"
			err = errors.New(reason)
		}
		evidence = append(evidence, []any{r.ID, events.Hash(r.Value), reason})
		if err != nil {
			if r.At.IsZero() || r.At.UnixMilli() < 1 || (source == "" && r.Topic == "") || r.Partition < 0 {
				return nil, ErrPause
			}
			d := statwindow.Date(r.At)
			if d < statwindow.Start(now).Format("2006-01-02") || r.At.After(now.Add(5*time.Minute)) {
				return nil, ErrPause
			}
			row := map[string]any{"payload_hash": events.Hash(r.Value), "reason": reason, "ingested_at": b.At}
			if source == "" {
				row["kafka_record_date"], row["kafka_topic"], row["kafka_partition"], row["kafka_offset"], row["kafka_record_at"] = d, r.Topic, r.Partition, r.ID, Stamp(r.At)
			} else {
				row["record_date"], row["observer_source_id"], row["observer_record_id"], row["record_at"] = d, source, r.ID, Stamp(r.At)
			}
			b.Rejected = append(b.Rejected, row)
			continue
		}
		// The quota envelope travels through the spool and Kafka. Doris receives
		// the existing statistical event and computes its hash from that event.
		statistical := *e
		statistical.QuotaCharge = nil
		canonical, _ := events.Canonical(&statistical)
		var row map[string]any
		json.Unmarshal(canonical, &row)
		delete(row, "usage")
		if e.Usage == nil {
			for _, name := range tokenNames {
				row[name] = nil
				row[name+"_source"] = nil
			}
		} else {
			for i, t := range events.Tokens(e.Usage) {
				row[tokenNames[i]] = t.Value
				row[tokenNames[i]+"_source"] = t.Source
			}
		}
		for _, n := range []string{"terminal_observed", "usage_eligible", "raw_usage_truncated"} {
			if row[n] == true {
				row[n] = 1
			} else {
				row[n] = 0
			}
		}
		if e.ResponseStreaming != nil {
			row["response_streaming"] = 0
			if *e.ResponseStreaming {
				row["response_streaming"] = 1
			}
		}
		d := date(e.RequestStartedAtMs)
		h := events.Hash(canonical)
		row["request_date"] = d
		row["payload_hash"] = h
		row["identity_hash"] = events.IdentityHash(e)
		row["event_json"] = string(canonical)
		if source == "" {
			row["kafka_topic"], row["kafka_partition"], row["kafka_offset"] = r.Topic, r.Partition, r.ID
		} else {
			row["observer_source_id"], row["observer_record_id"] = source, r.ID
		}
		row["ingested_at"] = b.At
		b.Raw = append(b.Raw, row)
		b.Events = append(b.Events, e)
		b.Dates[d] = append(b.Dates[d], h)
	}
	if source == "" {
		b.ID = events.Tuple([]any{1, b.Topic, b.Partition, b.First, b.Last, evidence})
	} else {
		b.ID = events.Tuple([]any{1, source, b.First, b.Last, evidence})
	}
	var err error
	if b.Loads["events_raw"], err = encodeRowsContext(ctx, b.Raw); err != nil {
		return nil, err
	}
	if b.Loads[b.RejectionTable()], err = encodeRowsContext(ctx, b.Rejected); err != nil {
		return nil, err
	}
	return b, nil
}

var tokenNames = []string{"input_tokens", "output_tokens", "cached_read_tokens", "cached_write_tokens", "reasoning_tokens", "reported_total_tokens"}

func EncodeRows(rs []map[string]any) []byte {
	b, _ := encodeRowsContext(context.Background(), rs)
	return b
}

func encodeRowsContext(ctx context.Context, rs []map[string]any) ([]byte, error) {
	var b []byte
	for _, r := range rs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, _ := json.Marshal(r)
		b = append(b, v...)
		b = append(b, '\n')
	}
	return b, ctx.Err()
}
func (b *Batch) RejectionTable() string {
	if b.Source != "" {
		return "observer_ingest_rejections"
	}
	return "ingest_rejections"
}

func Label(table string, b *Batch, body []byte) string {
	if b.Source != "" {
		return table + "_" + events.Tuple([]any{1, b.ID, events.Hash(body)})
	}
	return table + "_" + events.Tuple([]any{1, b.Topic, b.Partition, b.First, b.Last, events.Hash(body)})
}
func sorted(xs []string) []string {
	m := map[string]bool{}
	for _, x := range xs {
		m[x] = true
	}
	out := []string{}
	for x := range m {
		out = append(out, x)
	}
	sort.Strings(out)
	return out
}
func (b *Batch) String() string {
	return fmt.Sprintf("%s/%d/%d-%d", b.Topic, b.Partition, b.First, b.Last)
}
