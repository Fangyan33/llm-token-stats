package consumer

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/events"
	"github.com/Fangyan33/llm-token-stats/pkg/credentials"
	q "github.com/Fangyan33/llm-token-stats/pkg/tokenquota"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestQuotaEnvelopeDoesNotReachDoris(t *testing.T) {
	body, err := os.ReadFile("../../testdata/collection/usage-known.json")
	if err != nil {
		t.Fatal(err)
	}
	var event events.Event
	if err := json.Unmarshal(body, &event); err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(event.EventCreatedAtMs)
	cfg := config.Consumer{Bytes: 4 << 20, AcceptedConfigs: []string{event.ConfigVersion}}
	freeze := func() *Batch {
		t.Helper()
		body, err := events.Canonical(&event)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := Freeze([]*kgo.Record{{Topic: "test", Key: []byte(event.ObservationID), Value: body, Timestamp: now}}, cfg, now)
		if err != nil || len(batch.Events) != 1 {
			t.Fatalf("event rejected: %v", err)
		}
		return batch
	}
	baseline := freeze()
	event.QuotaCharge = &q.Charge{Service: "default/service-1", APIKeyHash: credentials.HashAPIKey([]byte("key001")), UserID: "alice",
		Input: *event.Usage.InputTokens.Value, Output: *event.Usage.OutputTokens.Value, Resolution: "pending_rule"}
	quota := freeze()
	if quota.Events[0].QuotaCharge == nil {
		t.Fatal("missing in-memory quota envelope")
	}
	if !bytes.Equal(baseline.Loads["events_raw"], quota.Loads["events_raw"]) {
		t.Fatal("quota changed the Doris payload")
	}
}
