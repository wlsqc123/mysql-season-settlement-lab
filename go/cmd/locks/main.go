// Standalone client for the isolated instance created by contention/run.py.
package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"math/rand"
	"os"
	"strings"
	"sync"
	"time"
)

var ctx = context.Background()
var db *sql.DB
var observer *sql.Conn
var workers []*sql.Conn

type record map[string]any

var enc = json.NewEncoder(os.Stdout)

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func require(b bool) {
	if !b {
		panic("invariant failed")
	}
}
func emit(r record)                                 { must(enc.Encode(r)) }
func exec(c *sql.Conn, q string, args ...any) error { _, e := c.ExecContext(ctx, q, args...); return e }
func scalar(c *sql.Conn, q string) string {
	var s string
	must(c.QueryRowContext(ctx, q).Scan(&s))
	return s
}
func code(e error) int {
	if e == nil {
		return 0
	}
	var me *mysql.MySQLError
	if !errors.As(e, &me) {
		panic(e)
	}
	return int(me.Number)
}
func id(c *sql.Conn) string { return scalar(c, "SELECT CONNECTION_ID()") }
func status(name string) int {
	var n string
	var v int
	if name == "Innodb_deadlocks" {
		must(observer.QueryRowContext(ctx, "SELECT COUNT FROM information_schema.innodb_metrics WHERE NAME='lock_deadlocks' AND STATUS='enabled'").Scan(&v))
		return v
	}
	must(observer.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE '"+name+"'").Scan(&n, &v))
	return v
}
func apply(c *sql.Conn, key string, a, amount int) (string, error) {
	if e := exec(c, "CALL apply_payout(?,?,?,@result)", key, a, amount); e != nil {
		return "", e
	}
	return scalar(c, "SELECT @result"), nil
}
func waitEdge(label, waiter, holder string) {
	q := "SELECT wt.PROCESSLIST_ID,bt.PROCESSLIST_ID,r.OBJECT_NAME,r.INDEX_NAME,r.LOCK_DATA,r.LOCK_MODE,b.LOCK_MODE,r.LOCK_STATUS,b.LOCK_STATUS " +
		"FROM performance_schema.data_lock_waits w JOIN performance_schema.data_locks r ON r.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID AND r.ENGINE=w.ENGINE " +
		"JOIN performance_schema.data_locks b ON b.ENGINE_LOCK_ID=w.BLOCKING_ENGINE_LOCK_ID AND b.ENGINE=w.ENGINE " +
		"JOIN performance_schema.threads wt ON wt.THREAD_ID=w.REQUESTING_THREAD_ID JOIN performance_schema.threads bt ON bt.THREAD_ID=w.BLOCKING_THREAD_ID " +
		"WHERE wt.PROCESSLIST_ID=? AND bt.PROCESSLIST_ID=? LIMIT 1"
	end := time.Now().Add(4 * time.Second)
	for time.Now().Before(end) {
		var w, h, table, index, data, wm, bm, ws, bs string
		e := observer.QueryRowContext(ctx, q, waiter, holder).Scan(&w, &h, &table, &index, &data, &wm, &bm, &ws, &bs)
		if e == sql.ErrNoRows {
			time.Sleep(2 * time.Millisecond)
			continue
		}
		must(e)
		require(ws == "WAITING" && bs == "GRANTED")
		emit(record{"type": "edge", "case": label, "waiter": w, "blocker": h, "table": table, "index": index, "data": data, "requested": wm, "held": bm, "status": ws + "/" + bs})
		return
	}
	panic("no edge " + label)
}
func latest(label string) {
	var a, b, s string
	must(observer.QueryRowContext(ctx, "SHOW ENGINE INNODB STATUS").Scan(&a, &b, &s))
	start := strings.Index(s, "LATEST DETECTED DEADLOCK")
	require(start >= 0)
	end := strings.Index(s[start:], "*** WE ROLL BACK TRANSACTION")
	require(end > 0)
	emit(record{"type": "deadlock", "case": label, "report": strings.Split(s[start+end:], "\n")[0], "detail": s[start : start+end]})
}
func lock(c *sql.Conn, a int) error {
	var n int
	return c.QueryRowContext(ctx, "SELECT balance FROM accounts WHERE account_id=? FOR UPDATE", a).Scan(&n)
}
func request(c *sql.Conn, key string, a, amount int) error {
	return exec(c, "INSERT INTO payout_requests(request_id,account_id,amount) VALUES(?,?,?)", key, a, amount)
}
func credit(c *sql.Conn, key string, a, amount int) error {
	if e := exec(c, "UPDATE accounts SET balance=balance+? WHERE account_id=?", amount, a); e != nil {
		return e
	}
	return exec(c, "INSERT INTO payout_ledger(request_id,account_id,delta) VALUES(?,?,?)", key, a, amount)
}
func one(c *sql.Conn, key string, a int) error {
	if e := lock(c, a); e != nil {
		return e
	}
	if e := request(c, key, a, a+10); e != nil {
		return e
	}
	return credit(c, key, a, a+10)
}

// Deterministic cycle: observe the first edge before letting B close the cycle.
func cycle(fk bool, round int) {
	a, b := workers[0], workers[1]
	label := "pair"
	if fk {
		label = "fk"
	}
	prefix := fmt.Sprintf("%s-%d-", label, round)
	wa, hb := id(a), id(b)
	before := status("Innodb_deadlocks")
	for i, c := range []*sql.Conn{a, b} {
		must(exec(c, "START TRANSACTION"))
		if fk {
			must(request(c, prefix+fmt.Sprint(i), 1, 11))
		} else {
			must(one(c, prefix+fmt.Sprint(i, "a"), 1+i))
		}
	}
	require(scalar(a, "SELECT COUNT(*) FROM performance_schema.events_transactions_current WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND STATE='ACTIVE' AND AUTOCOMMIT='NO'") == "1")
	second := func(c *sql.Conn, i int) error {
		if fk {
			return credit(c, prefix+fmt.Sprint(i), 1, 11)
		}
		return one(c, prefix+fmt.Sprint(i, "b"), 2-i)
	}
	ch := make(chan error, 1)
	go func() { ch <- second(a, 0) }()
	waitEdge(prefix, wa, hb)
	eb := second(b, 1)
	ea := <-ch
	victim := 0
	if code(eb) == 1213 {
		victim = 1
		must(ea)
	} else {
		require(code(ea) == 1213)
		must(eb)
	}
	must(exec(workers[1-victim], "COMMIT"))
	v := workers[victim]
	require(scalar(v, "SELECT COUNT(*) FROM performance_schema.events_transactions_current WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND STATE='ACTIVE' AND AUTOCOMMIT='NO'") == "0")
	missing := scalar(observer, "SELECT COUNT(*) FROM payout_requests WHERE request_id LIKE '"+prefix+fmt.Sprint(victim)+"%'")
	require(missing == "0" && status("Innodb_deadlocks") == before+1)
	if round == 1 {
		latest(label)
	}
	if fk {
		s, e := apply(v, prefix+fmt.Sprint(victim), 1, 11)
		must(e)
		require(s == "APPLIED")
	} else {
		must(exec(v, "START TRANSACTION"))
		must(one(v, prefix+fmt.Sprint(victim, "a"), 1+victim))
		must(second(v, victim))
		must(exec(v, "COMMIT"))
	}
	emit(record{"type": "cycle", "case": label, "round": round, "victim": victim, "a": wa, "b": hb, "code": 1213, "victim_rows_before_retry": 0})
}
func singleProbe() {
	a, b := workers[0], workers[1]
	wa, hb := id(a), id(b)
	must(exec(b, "START TRANSACTION"))
	must(lock(b, 1))
	done := make(chan string, 1)
	go func() { s, e := apply(a, "held", 1, 11); must(e); done <- s }()
	waitEdge("single", wa, hb)
	s, e := apply(workers[2], "free", 2, 12)
	must(e)
	require(s == "APPLIED")
	must(exec(b, "COMMIT"))
	require(<-done == "APPLIED")
	must(exec(b, "START TRANSACTION"))
	must(lock(b, 1))
	must(exec(a, "SET SESSION innodb_lock_wait_timeout=1"))
	_, e = apply(a, "timeout", 1, 11)
	require(code(e) == 1205 && scalar(a, "SELECT COUNT(*) FROM performance_schema.events_transactions_current WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND STATE='ACTIVE' AND AUTOCOMMIT='NO'") == "0")
	must(exec(b, "ROLLBACK"))
	must(exec(a, "SET SESSION innodb_lock_wait_timeout=8"))
	s, e = apply(a, "timeout", 1, 11)
	must(e)
	require(s == "APPLIED")
	emit(record{"type": "timeout", "code": 1205, "retry": s})
}
func indexProbe(indexed bool) {
	a, b := workers[0], workers[1]
	wa, hb := id(a), id(b)
	label := "scan"
	if indexed {
		label = "range"
		must(exec(observer, "ALTER TABLE payout_ledger ADD INDEX ix_delta(delta,ledger_id)"))
	}
	must(exec(b, "START TRANSACTION"))
	stmt := "SELECT ledger_id FROM payout_ledger WHERE delta=777 FOR UPDATE"
	plan := scalar(observer, "EXPLAIN FORMAT=JSON "+stmt)
	require(scalar(b, stmt) == "1")
	var count int
	must(observer.QueryRowContext(ctx, "SELECT COUNT(*) FROM performance_schema.data_locks WHERE OBJECT_NAME='payout_ledger' AND LOCK_TYPE='RECORD' AND LOCK_STATUS='GRANTED'").Scan(&count))
	must(exec(a, "START TRANSACTION"))
	done := make(chan error, 1)
	go func() { done <- exec(a, "SELECT ledger_id FROM payout_ledger WHERE ledger_id=50 FOR UPDATE") }()
	if !indexed {
		waitEdge(label, wa, hb)
		must(exec(b, "ROLLBACK"))
	}
	must(<-done)
	if indexed {
		must(exec(b, "ROLLBACK"))
	}
	must(exec(a, "ROLLBACK"))
	emit(record{"type": "scope", "case": label, "records": count, "plan": json.RawMessage(plan), "blocked": !indexed})
	if indexed {
		must(exec(observer, "ALTER TABLE payout_ledger DROP INDEX ix_delta"))
	}
}
func verify(label string) {
	rows, e := observer.QueryContext(ctx, "SELECT r.request_id,r.account_id,r.amount,l.account_id,l.delta FROM payout_requests r LEFT JOIN payout_ledger l ON l.request_id=r.request_id ORDER BY r.request_id")
	must(e)
	hash := sha256.New()
	totals := [5]int{}
	n := 0
	for rows.Next() {
		var k string
		var a, v, la, lv int
		must(rows.Scan(&k, &a, &v, &la, &lv))
		require(a == la && v == lv)
		fmt.Fprintf(hash, "%s:%d:%d\n", k, a, v)
		totals[a] += v
		n++
	}
	must(rows.Err())
	must(rows.Close())
	require(scalar(observer, "SELECT COUNT(*) FROM payout_ledger") == fmt.Sprint(n))
	for i := 1; i <= 4; i++ {
		require(scalar(observer, fmt.Sprintf("SELECT balance FROM accounts WHERE account_id=%d", i)) == fmt.Sprint(totals[i]))
	}
	emit(record{"type": "audit", "case": label, "n": n, "balances": totals[1:], "sha256": fmt.Sprintf("%x", hash.Sum(nil))})
}
func reset() {
	for _, s := range []string{"DELETE FROM payout_ledger", "DELETE FROM payout_requests", "UPDATE accounts SET balance=0"} {
		must(exec(observer, s))
	}
}
func replay() {
	var wg sync.WaitGroup
	out := make(chan string, 4)
	start := make(chan struct{})
	for _, c := range workers {
		wg.Add(1)
		go func(c *sql.Conn) { defer wg.Done(); <-start; s, e := apply(c, "same-key", 1, 11); must(e); out <- s }(c)
	}
	close(start)
	wg.Wait()
	close(out)
	m := map[string]int{}
	for r := range out {
		m[r]++
	}
	require(m["APPLIED"] == 1 && m["REPLAYED"] == 3)
	_, e := apply(workers[0], "same-key", 1, 12)
	require(code(e) == 1644)
	emit(record{"type": "replay", "results": m, "conflict": code(e)})
}
func pair(c *sql.Conn, key string, first int) error {
	if e := exec(c, "START TRANSACTION"); e != nil {
		return e
	}
	for _, a := range []int{first, 3 - first} {
		if e := one(c, key+fmt.Sprint(a), a); e != nil {
			must(exec(c, "ROLLBACK"))
			return e
		}
	}
	return exec(c, "COMMIT")
}

type sample struct {
	Worker, Seq, Retries int
	Us                   int64
}

func bench(kind string, round, per int) {
	reset()
	before := status("Innodb_deadlocks")
	waits := status("Innodb_row_lock_waits")
	var wg, ready sync.WaitGroup
	start := make(chan struct{})
	result := make([]sample, per*4)
	for w, c := range workers {
		wg.Add(1)
		ready.Add(1)
		go func(w int, c *sql.Conn) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(int64(round*100 + w)))
			ready.Done()
			<-start
			for j := 0; j < per; j++ {
				key := fmt.Sprintf("w%d-%03d-", w, j)
				t := time.Now()
				tries := 0
				if kind == "hot" || kind == "split" {
					a := 1
					if kind == "split" {
						a = w + 1
					}
					s, e := apply(c, key, a, a+10)
					must(e)
					require(s == "APPLIED")
				} else {
					first := 1
					if kind == "opposite" {
						first += w % 2
					}
					for {
						e := pair(c, key, first)
						if e == nil {
							break
						}
						if code(e) != 1213 || tries >= 40 {
							panic(e)
						}
						tries++
						time.Sleep(time.Duration(1+rnd.Intn(1<<minInt(tries, 5))) * time.Millisecond)
					}
				}
				result[w*per+j] = sample{w, j, tries, time.Since(t).Microseconds()}
			}
		}(w, c)
	}
	ready.Wait()
	t := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(t).Microseconds()
	total := 0
	for _, s := range result {
		total += s.Retries
	}
	require(status("Innodb_deadlocks")-before == total)
	emit(record{"type": "bench", "case": kind, "round": round, "elapsed_us": elapsed, "waits": status("Innodb_row_lock_waits") - waits, "deadlocks": total, "samples": result})
	verify(fmt.Sprintf("%s-%d", kind, round))
}
func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
func main() {
	var e error
	db, e = sql.Open("mysql", "root@unix(/var/run/mysqld/mysqld.sock)/ops_lab?interpolateParams=true&readTimeout=20s&writeTimeout=10s")
	must(e)
	defer db.Close()
	observer, e = db.Conn(ctx)
	must(e)
	defer observer.Close()
	require(scalar(observer, "SELECT @@skip_networking AND @@innodb_deadlock_detect AND @@performance_schema AND @@transaction_isolation='REPEATABLE-READ' AND @@innodb_rollback_on_timeout=0") == "1")
	require(scalar(observer, "SELECT marker FROM contention_sandbox") == "local-only-v1")
	must(exec(observer, "UPDATE performance_schema.setup_consumers SET ENABLED='YES' WHERE NAME='events_transactions_current'"))
	require(scalar(observer, "SELECT COUNT(*) FROM accounts") == "0")
	emit(record{"type": "env", "mysql": scalar(observer, "SELECT VERSION()"), "settings": scalar(observer, "SELECT CONCAT_WS('/',@@transaction_isolation,@@innodb_lock_wait_timeout,@@sync_binlog,@@innodb_flush_log_at_trx_commit,@@innodb_buffer_pool_size)")})
	for i := 0; i < 4; i++ {
		c, e := db.Conn(ctx)
		must(e)
		defer c.Close()
		workers = append(workers, c)
	}
	must(exec(observer, "INSERT INTO accounts(account_id,balance) VALUES (1,0),(2,0),(3,0),(4,0)"))
	if len(os.Args) == 2 && os.Args[1] == "--boundary" {
		boundary()
		return
	}
	for i := 1; i <= 100; i++ {
		amount := 11
		if i == 1 {
			amount = 777
		}
		s, e := apply(observer, fmt.Sprintf("seed-%03d", i), 1, amount)
		must(e)
		require(s == "APPLIED")
	}
	indexProbe(false)
	indexProbe(true)
	verify("scope")
	reset()
	singleProbe()
	replay()
	for i := 1; i <= 5; i++ {
		cycle(true, i)
		cycle(false, i)
	}
	verify("diagnostic")
	fmt.Fprintln(os.Stderr, "diagnostics passed")
	kinds := []string{"hot", "opposite", "split", "ordered"}
	for r := 0; r <= 8; r++ {
		for i := 0; i < 4; i++ {
			k := kinds[(i+r)%4]
			per := 40
			if r == 0 {
				per = 5
			}
			bench(k, r, per)
		}
		fmt.Fprintln(os.Stderr, "round", r, "passed")
	}
}
