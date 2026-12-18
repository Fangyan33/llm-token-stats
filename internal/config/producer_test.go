package config

import (
	"github.com/Fangyan33/llm-token-stats/pkg/configdiag"
	"os"
	"path/filepath"
	"testing"
)

func TestProducerDefaultsAndCoupledLimits(t *testing.T) {
	c := Kafka{}
	if err := c.ProducerDefaults(); err != nil || c.ProducerMaxRecords != 16384 || c.ProducerMaxBytes != 64<<20 || c.ProducerWatchdogMS <= c.ProducerDeliveryMS {
		t.Fatal(c, err)
	}
	for _, change := range []func(*Kafka){
		func(c *Kafka) { c.ProducerMaxRecords = -1 },
		func(c *Kafka) { c.ProducerMaxBytes = 32767 },
		func(c *Kafka) { c.ProducerBatchBytes = c.ProducerMaxBytes + 1 },
		func(c *Kafka) { c.ProducerDeliveryMS = 999 },
		func(c *Kafka) { c.ProducerWatchdogMS = c.ProducerDeliveryMS },
		func(c *Kafka) { c.ProducerLingerMS = -1 },
	} {
		bad := c
		change(&bad)
		if bad.ProducerDefaults() == nil {
			t.Fatal("invalid coupled producer settings accepted", bad)
		}
	}
	c = Kafka{ProducerMaxBytes: 32768, ProducerDeliveryMS: 20000}
	if err := c.ProducerDefaults(); err != nil || c.ProducerBatchBytes > c.ProducerMaxBytes || c.ProducerWatchdogMS != 22000 {
		t.Fatal("dependent defaults not derived", c, err)
	}
}

func TestObserverDirectConfigAndLegacySpool(t *testing.T) {
	t.Setenv("POD_UID", "test-pod")
	raw, err := os.ReadFile("../../configs/observer.doris.production.example.json")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "observer.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := ReadObserver(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Observer.OutputMode != "doris" || cfg.Observer.DorisBatch.Rows != 10000 || cfg.Observer.DorisBatch.FlushMS != 60000 || cfg.Kafka.SpoolMaxBytes != 16<<30 || len(cfg.Kafka.Brokers) != 0 {
		t.Fatalf("unexpected defaults: %+v", cfg.Observer.DorisBatch)
	}
	if _, err := ReadConsumer(path); err == nil {
		t.Fatal("Consumer accepted a configuration without Kafka")
	}

	cfg.Kafka.SpoolMaxBytes = 1024
	if err := cfg.ObserverDefaults(); configdiag.Find(err) == nil || configdiag.Find(err).Issues[0].Field != "observer.spool_max_bytes" {
		t.Fatalf("conflicting legacy value: %v", err)
	}
}

func TestObserverDorisEnvironment(t *testing.T) {
	t.Setenv("POD_UID", "test-pod")
	t.Setenv("DORIS_FE_URL", "http://shared:8040")
	t.Setenv("DORIS_DATABASE", "shared")
	t.Setenv("DORIS_DSN", "root@tcp(shared:9030)/other")
	path := "../../configs/observer.doris.production.example.json"
	cfg, err := ReadObserver(path)
	if err != nil || cfg.Doris.FE != "http://shared:8040" || cfg.Doris.Database != "shared" {
		t.Fatalf("environment override failed: %v", err)
	}
	if _, err := cfg.Doris.ParseDSN("test"); err == nil {
		t.Fatal("accepted inconsistent DSN database")
	}
	t.Setenv("DORIS_DATABASE", "")
	if _, err := ReadObserver(path); err == nil {
		t.Fatal("accepted empty database override")
	}
}
