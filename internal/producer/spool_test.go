package producer

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/Fangyan33/llm-token-stats/internal/config"
	"github.com/Fangyan33/llm-token-stats/internal/health"
	"github.com/twmb/franz-go/pkg/kgo"
)

func testSpool(t *testing.T, dir string) *Producer {
	t.Helper()
	p := &Producer{cfg: config.Kafka{SpoolDir: dir, SpoolMaxBytes: 4}, h: &health.State{}}
	if err := p.cfg.ProducerDefaults(); err != nil {
		t.Fatal(err)
	}
	if err := p.openSpool(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.db.Close(); p.lock.Close() })
	return p
}

func TestSpoolCrashRecovery(t *testing.T) {
	if dir := os.Getenv("SPOOL_CRASH_TEST_DIRECTORY"); dir != "" {
		p := testSpool(t, dir)
		if err := p.store([]*kgo.Record{{Topic: "original", Key: []byte("k"), Value: []byte("v")}}, 2); err != nil {
			t.Fatal(err)
		}
		// Model a delivered record whose Kafka confirmation has not committed locally.
		if _, err := p.db.Exec("UPDATE pending SET due=9223372036854775807"); err != nil {
			t.Fatal(err)
		}
		proc, err := os.FindProcess(os.Getpid())
		if err != nil {
			t.Fatal(err)
		}
		if err = proc.Kill(); err != nil {
			t.Fatal(err)
		}
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSpoolCrashRecovery$")
	cmd.Env = append(os.Environ(), "SPOOL_CRASH_TEST_DIRECTORY="+dir)
	var exit *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != -1 {
		t.Fatalf("child exit: %v", err)
	}
	p := testSpool(t, dir)
	var topic, k, v string
	if err := p.db.QueryRow("SELECT topic,k,v FROM pending WHERE due<=?", time.Now().UnixMilli()).Scan(&topic, &k, &v); err != nil || topic != "original" || k != "k" || v != "v" {
		t.Fatalf("recovery %q %q %q %v", topic, k, v, err)
	}
}

func TestSpoolCapacityAndIndependentAcks(t *testing.T) {
	p := testSpool(t, t.TempDir())
	record := &kgo.Record{Topic: "test", Key: []byte("k"), Value: []byte("v")}
	write := func() { p.input <- record; p.pendingBytes += 2; p.pendingCount++; p.flush() }
	write()
	write()
	write()
	if p.diskBytes != 4 || p.diskCount != 2 {
		t.Fatal("capacity accounting", p.diskBytes, p.diskCount)
	}
	p.inflightCount, p.inflightBytes = 2, 4
	if err := p.settle([]delivery{{id: 1, size: 2}, {id: 2, size: 2, ok: true}}); err != nil {
		t.Fatal(err)
	}
	var due int64
	if err := p.db.QueryRow("SELECT due FROM pending WHERE id=1").Scan(&due); err != nil || due <= time.Now().UnixMilli() {
		t.Fatal("failed row not deferred", due, err)
	}
	if err := p.db.QueryRow("SELECT due FROM pending WHERE id=2").Scan(&due); err != sql.ErrNoRows {
		t.Fatal(err)
	}
	if _, err := p.db.Exec("PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	write()
	if p.diskCount != 1 {
		t.Fatal("write failure changed pending data")
	}
	if _, err := p.db.Exec("PRAGMA query_only=OFF"); err != nil {
		t.Fatal(err)
	}
	write()
	if p.diskCount != 2 {
		t.Fatal("admission did not recover")
	}
}

func TestSQLiteFullPreservesCommittedRecords(t *testing.T) {
	p := testSpool(t, t.TempDir())
	p.cfg.SpoolMaxBytes = 1 << 20
	small := &kgo.Record{Topic: "original", Key: []byte("k"), Value: []byte("v")}
	p.input <- small
	p.pendingCount = 1
	p.pendingBytes = 2
	p.flush()
	var pages int
	if err := p.db.QueryRow("PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := p.db.Exec(fmt.Sprintf("PRAGMA max_page_count=%d", pages)); err != nil {
		t.Fatal(err)
	}
	large := &kgo.Record{Topic: "original", Key: []byte("k"), Value: make([]byte, 32000)}
	if err := p.store([]*kgo.Record{large}, 32001); err == nil || spoolFailureReason(err) != "disk_full" {
		t.Fatalf("expected SQLite full: %v", err)
	}
	var key, value string
	if err := p.db.QueryRow("SELECT k,v FROM pending").Scan(&key, &value); err != nil || key != "k" || value != "v" {
		t.Fatal("committed event missing", err)
	}
	if _, err := p.db.Exec("PRAGMA max_page_count=1000"); err != nil {
		t.Fatal(err)
	}
	if err := p.store([]*kgo.Record{large}, 32001); err != nil {
		t.Fatal("did not recover", err)
	}
}
