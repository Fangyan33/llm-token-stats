//go:build integration

package integration

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type delayedBatchTransport struct {
	base    http.RoundTripper
	entered chan string
	calls   atomic.Int32
}

func (d *delayedBatchTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	for _, table := range []string{"events_raw", "ingest_rejections", "summary_dirty_notifications", "consumer_batch_receipts"} {
		if !strings.HasSuffix(req.URL.Path, "/"+table+"/_stream_load") {
			continue
		}
		d.calls.Add(1)
		select {
		case d.entered <- table:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		// Each request exceeds the old 15-second HTTP timeout; four sequential
		// loads exceed the old batch, round and group rebalance timeouts.
		timer := time.NewTimer(16 * time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		break
	}
	return d.base.RoundTrip(req)
}

func TestConsumerSlowBatchAndRebalance(t *testing.T) {
	db, cl := database(t), kafka(t)
	topic, group := batchingTopic(t, cl)
	s := localStore(t, "http://llm-token-stats-doris:8040")
	delay := &delayedBatchTransport{base: http.DefaultTransport, entered: make(chan string, 8)}
	s.HTTP.Transport = delay
	first := startBatchingConsumerWithStore(t, s, topic, group, 2, 4<<20, 600000)
	eventually(t, func() bool { return first.health.Ready.Load() })
	body, id := syntheticBatchUsage(t)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	started := time.Now()
	if err := cl.ProduceSync(ctx,
		&kgo.Record{Topic: topic, Partition: 0, Key: []byte(id), Value: body},
		&kgo.Record{Topic: topic, Partition: 0, Value: []byte(`{}`)},
	).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var second *runningBatchConsumer
	for i, want := range []string{"events_raw", "ingest_rejections", "summary_dirty_notifications", "consumer_batch_receipts"} {
		select {
		case got := <-delay.entered:
			if got != want {
				t.Fatalf("load %d = %s, want %s; slow batch retried or changed order", i, got, want)
			}
		case <-ctx.Done():
			t.Fatalf("slow batch did not reach %s: %v", want, ctx.Err())
		}
		if i == 0 {
			// Joining while the first load is blocked requests a real group
			// rebalance. The first worker must finish before giving up ownership.
			second = startBatchingConsumer(t, topic, group, 2, 4<<20, 600000)
		}
	}
	// The final load is still delayed: earlier visible tables do not permit
	// committing Kafka offsets before the receipt is also confirmed.
	check, stop := context.WithTimeout(ctx, 2*time.Second)
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = group
	req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{0}}}
	resp, err := req.RequestWith(check, cl)
	stop()
	if err != nil || len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("read in-flight batch offset: %v", err)
	}
	if resp.Topics[0].Partitions[0].Offset >= 2 {
		t.Fatal("offset committed before the delayed receipt was visible")
	}
	waitBatchCommit(t, cl, topic, group, 0, 2)
	eventually(t, func() bool {
		if !first.health.Ready.Load() || !second.health.Ready.Load() {
			return false
		}
		firstID, _ := first.worker.Client.GroupMetadata()
		secondID, _ := second.worker.Client.GroupMetadata()
		check, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups = []string{group}
		resp, err := req.RequestWith(check, cl)
		if err != nil || len(resp.Groups) != 1 || resp.Groups[0].ErrorCode != 0 || resp.Groups[0].State != "Stable" || len(resp.Groups[0].Members) != 2 {
			return false
		}
		// UncommittedOffsets omits both fully committed and empty partitions;
		// check the coordinator's actual assignments for these two workers.
		partitions := map[int32]bool{}
		for _, member := range resp.Groups[0].Members {
			if member.MemberID != firstID && member.MemberID != secondID {
				return false
			}
			assignment := kmsg.NewConsumerMemberAssignment()
			if assignment.ReadFrom(member.MemberAssignment) != nil || len(assignment.Topics) != 1 || assignment.Topics[0].Topic != topic || len(assignment.Topics[0].Partitions) != 1 {
				return false
			}
			p := assignment.Topics[0].Partitions[0]
			if (p != 0 && p != 1) || partitions[p] {
				return false
			}
			partitions[p] = true
		}
		return len(partitions) == 2
	})
	if delay.calls.Load() != 4 {
		t.Fatalf("slow batch unexpectedly retried: %d load attempts", delay.calls.Load())
	}
	for _, table := range []string{"events_raw", "ingest_rejections", "consumer_batch_receipts"} {
		var count int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM metering_development."+table+" WHERE kafka_topic=?", topic).Scan(&count); err != nil || count != 1 {
			t.Fatalf("%s rows = %d, error = %v", table, count, err)
		}
	}
	t.Logf("four sequential Stream Loads committed and rebalanced after %s without retry", time.Since(started))
}
