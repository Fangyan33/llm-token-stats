// 独立的 SQLite 待发队列性能 demo。Kafka 成功回调由本地精确比对模拟。
package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const tick = 10 * time.Millisecond
const topic = "llm-metering-events"

func check(err error) {
	if err != nil {
		panic(err)
	}
}

type eventTemplate struct {
	payload []byte
	oldKey  []byte
}

func loadTemplate(path string) eventTemplate {
	payload, err := os.ReadFile(path)
	check(err)
	var e struct {
		ObservationID string `json:"observation_id"`
	}
	check(json.Unmarshal(payload, &e))
	if len(e.ObservationID) != 36 {
		panic("fixture 缺少有效的 observation_id")
	}
	return eventTemplate{payload, []byte(e.ObservationID)}
}

type queue struct {
	db             *sql.DB
	path           string
	templates      [2]eventTemplate
	written, acked int
}

func (q *queue) open() {
	db, err := sql.Open("sqlite", q.path)
	check(err)
	q.db = db
	db.SetMaxOpenConns(1)
	var mode, version string
	check(db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode))
	_, err = db.Exec("PRAGMA synchronous=FULL")
	check(err)
	var syncMode int
	check(db.QueryRow("PRAGMA synchronous").Scan(&syncMode))
	check(db.QueryRow("SELECT sqlite_version()").Scan(&version))
	if mode != "wal" || syncMode != 2 {
		panic("SQLite 未启用 WAL + FULL")
	}
	_, err = db.Exec("CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY, due_ms INTEGER NOT NULL DEFAULT 0, topic TEXT NOT NULL, k BLOB NOT NULL, v BLOB NOT NULL)")
	check(err)
	_, err = db.Exec("CREATE INDEX IF NOT EXISTS pending_due ON pending(due_ms,id)")
	check(err)
	fmt.Printf("sqlite=%s journal=%s synchronous=%d\n", version, mode, syncMode)
}

func (q *queue) event(id int) ([]byte, []byte) {
	t := q.templates[(id-1)%2]
	k := []byte(fmt.Sprintf("00000000-0000-4000-8000-%012x", (id-1)/2))
	return k, bytes.ReplaceAll(t.payload, t.oldKey, k)
}

func (q *queue) insert(n int) {
	tx, err := q.db.Begin()
	check(err)
	stmt, err := tx.Prepare("INSERT INTO pending(id,topic,k,v) VALUES(?,?,?,?)")
	check(err)
	for i := 1; i <= n; i++ {
		id := q.written + i
		k, v := q.event(id)
		_, err = stmt.Exec(id, topic, k, v)
		check(err)
	}
	check(stmt.Close())
	check(tx.Commit())
	q.written += n
}

func (q *queue) deliver(n int) {
	rows, err := q.db.Query("SELECT id,topic,k,v FROM pending WHERE due_ms <= 0 ORDER BY due_ms,id LIMIT ?", n)
	check(err)
	var ids []any
	for rows.Next() {
		var id int
		var storedTopic string
		var key, value []byte
		check(rows.Scan(&id, &storedTopic, &key, &value))
		wantKey, wantValue := q.event(q.acked + len(ids) + 1)
		if id != q.acked+len(ids)+1 || storedTopic != topic || !bytes.Equal(key, wantKey) || !bytes.Equal(value, wantValue) {
			panic("模拟发送时读出的记录序号、topic、key 或内容有误")
		}
		ids = append(ids, id)
	}
	check(rows.Err())
	check(rows.Close())
	if len(ids) != n {
		panic("未读到预期条数")
	}
	// 一批精确的成功回调，单条 DELETE 语句构成独立的回收事务。
	params := strings.TrimSuffix(strings.Repeat("?,", n), ",")
	res, err := q.db.Exec("DELETE FROM pending WHERE id IN ("+params+")", ids...)
	check(err)
	deleted, err := res.RowsAffected()
	check(err)
	if deleted != int64(n) {
		panic("回收条数有误")
	}
	q.acked += n
}

func (q *queue) verify() int {
	var actual int
	check(q.db.QueryRow("SELECT count(*) FROM pending").Scan(&actual))
	if actual != q.written-q.acked {
		panic("数据库积压不等于已写减去已确认")
	}
	return actual
}

func p99ms(samples []time.Duration) float64 {
	slices.Sort(samples)
	return float64(samples[(99*len(samples)+99)/100-1]) / float64(time.Millisecond)
}

func footprintMiB(path string) float64 {
	var total int64
	for _, suffix := range []string{"", "-wal", "-shm"} {
		info, err := os.Stat(path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		check(err)
		total += info.Size()
	}
	return float64(total) / (1 << 20)
}

func (q *queue) phase(name string, rate, seconds, ackFactor, batch int) {
	start := time.Now()
	beforeWrite, beforeAck := q.written, q.acked
	var commits, delays []time.Duration
	for step := 1; step <= seconds*100; step++ {
		due := start.Add(time.Duration(step) * tick)
		time.Sleep(time.Until(due))
		n := step*rate/100 - (step-1)*rate/100
		for left := n; left > 0; {
			count := min(batch, left)
			begin := time.Now()
			q.insert(count)
			commits = append(commits, time.Since(begin))
			left -= count
		}
		if n > 0 {
			delays = append(delays, time.Since(due))
		}
		for left := min(n*ackFactor, q.written-q.acked); left > 0; {
			count := min(batch, left)
			q.deliver(count)
			left -= count
		}
	}
	elapsed := time.Since(start).Seconds()
	fmt.Printf("phase=%s seconds=%.3f written=%d written/s=%.1f acked=%d acked/s=%.1f pending=%d insert_batch_p99_ms=%.2f due_to_durable_p99_ms=%.2f db_wal_shm_MiB=%.1f\n",
		name, elapsed, q.written-beforeWrite, float64(q.written-beforeWrite)/elapsed, q.acked-beforeAck, float64(q.acked-beforeAck)/elapsed,
		q.verify(), p99ms(commits), p99ms(delays), footprintMiB(q.path))
}

func main() {
	parent := flag.String("dir", os.TempDir(), "创建临时数据库的现有目录，可指定 PVC 挂载点")
	fixtures := flag.String("fixtures", "../../testdata/collection", "仓库合成事件目录")
	rate := flag.Int("rate", 2315, "每秒新增事件数（单实例）")
	seconds := flag.Int("seconds", 30, "每阶段运行秒数")
	batch := flag.Int("batch", 64, "单笔事务最多事件数")
	flag.Parse()
	if *rate < 1 || *rate > 1000000 || *seconds < 1 || *seconds > 86400 || *batch < 1 || *batch > 1000 {
		panic("rate 取 1..1000000，seconds 取 1..86400，batch 取 1..1000")
	}
	dir, err := os.MkdirTemp(*parent, "observer-spool-bench-")
	check(err)
	defer os.RemoveAll(dir)
	q := queue{path: filepath.Join(dir, "pending.db"), templates: [2]eventTemplate{
		loadTemplate(filepath.Join(*fixtures, "request-started.canonical")),
		loadTemplate(filepath.Join(*fixtures, "usage-known.canonical")),
	}}
	fmt.Printf("go=%s cpu_parallelism=%d rate=%d seconds_per_phase=%d max_batch=%d tick=%s payload_bytes=%d,%d dir=%s\n",
		runtime.Version(), runtime.GOMAXPROCS(0), *rate, *seconds, *batch, tick, len(q.templates[0].payload), len(q.templates[1].payload), *parent)
	q.open()
	q.phase("正常", *rate, *seconds, 1, *batch)
	q.phase("中断", *rate, *seconds, 0, *batch)
	check(q.db.Close())
	q.open()
	fmt.Printf("reopened_pending=%d\n", q.verify())
	q.phase("追赶", *rate, *seconds, 2, *batch)
	if q.verify() != 0 {
		panic("恢复阶段结束后仍有积压")
	}
	check(q.db.Close())
}
