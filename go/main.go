package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"
)

type result struct {
	Engine, Path, Fault, Status, GTID, Error                              string
	N, B, AtCrash, DoneAtCrash, AddedAfter, Skipped, Attempts, Rows, Paid int
	Injected, Replay, Replica, Published                                  bool
	PublishMS, RecoveryMS, PrepareMS, StoreMS                             float64
	Load                                                                  map[string]any
}

var v result
var logFile *os.File
var started, crash, finish time.Time

func record(x any)        { must(json.NewEncoder(logFile).Encode(x)) }
func count(d *sql.DB) int { return scalar(d, "SELECT COUNT(*) FROM "+table()+" WHERE run_id=1") }
func targetChunk(n, b int) int {
	if n == 100000 && (b == 100 || b == 1000) {
		return 50000/b - 1
	}
	return 1
}
func inspectCrash() {
	// Acquiring the marker after killing the child fences unfinished writes.
	tx, e := db.Begin()
	must(e)
	defer tx.Rollback()
	q := "SELECT done FROM st_chunk WHERE k=" + strconv.Itoa(targetChunk(c.N, c.B))
	if c.Engine == "mysql" {
		q += " FOR UPDATE"
	}
	var n int
	must(tx.QueryRow(q).Scan(&n))
	must(tx.Commit())
	v.AtCrash = count(db)
	v.DoneAtCrash = scalar(db, "SELECT COUNT(*) FROM st_chunk WHERE done>0")
	want := map[string]int{"F1": 100, "F2": 100, "F3": 200, "F4": 203, "F5": 203}[c.Fault]
	if c.N == 100000 {
		want = 50000
		if c.Fault == "F2" {
			want -= c.B
		}
	}
	assert(v.AtCrash == want && v.DoneAtCrash == (want+c.B-1)/c.B, "bad durable boundary")
	pub := scalar(db, "SELECT active_run FROM st_publication WHERE season=1")
	if c.Fault == "F5" {
		assert(pub == 1 && scalar(db, "SELECT COUNT(*) FROM payout_ledger WHERE account_id>=1000000") == 1, "payment boundary")
	} else {
		assert(pub == 0, "partial publication")
	}
	record(map[string]any{"after_kill": v.AtCrash, "done_chunks": v.DoneAtCrash, "active_run": pub, "utc": time.Now().UTC()})
}
func child(a int) bool {
	exe, e := os.Executable()
	must(e)
	limit := 180 * time.Second
	if a == 2 {
		limit = 60 * time.Second
	}
	cc, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(cc, exe, "worker", c.Dir, strconv.Itoa(a))
	cmd.Stderr = os.Stderr
	stdout, e := cmd.StdoutPipe()
	must(e)
	control, e := cmd.StdinPipe()
	must(e)
	defer control.Close()
	must(cmd.Start())
	defer cmd.Process.Kill()
	dec := json.NewDecoder(stdout)
	for {
		var ev Event
		e = dec.Decode(&ev)
		if e == io.EOF {
			break
		}
		must(e)
		assert(ev.Attempt == a, "wrong attempt")
		record(ev)
		switch ev.Phase {
		case "published", "rejected", "empty":
			finish = time.Now()
			v.PublishMS = float64(finish.Sub(started).Microseconds()) / 1000
			if !crash.IsZero() {
				v.RecoveryMS = float64(finish.Sub(crash).Microseconds()) / 1000
			}
		case "prepared":
			v.PrepareMS = float64(ev.ElapsedUS) / 1000
		case "chunk":
			v.StoreMS += float64(ev.ElapsedUS) / 1000
			if a == 2 {
				v.AddedAfter += ev.Rows
			}
		case "skip":
			v.Skipped += ev.Rows
		case "REPLAYED":
			v.Replay = true
		}
		if ev.Phase == c.Fault && c.Fault != "" {
			assert(!v.Injected && a == 1, "double injection")
			must(logFile.Sync())
			v.Injected = true
			if c.Fault == "F6" || c.Fault == "F7" {
				if c.Fault == "F7" {
					run("UPDATE st_result SET amount=CASE rnk WHEN 1 THEN 10 ELSE 100 END WHERE run_id=1 AND rnk IN (1,203)")
				} else {
					run("UPDATE st_result SET amount=amount+1 WHERE run_id=1 AND seq=1")
				}
				_, e = fmt.Fprintln(control, "continue")
				must(e)
				continue
			}
			crash = time.Now()
			must(cmd.Process.Kill())
			assert(cmd.Wait() != nil, "worker not interrupted")
			inspectCrash()
			return true
		}
	}
	must(cmd.Wait())
	return false
}
func verify(d *sql.DB) {
	assert(scalar(d, "SELECT COUNT(*) FROM st_run WHERE fingerprint=?", c.Fingerprint) == 1, "manifest mismatch")
	pub := scalar(d, "SELECT active_run FROM st_publication WHERE season=1")
	if c.Fault == "F6" || c.Fault == "F7" {
		assert(pub == 0 && scalar(d, "SELECT COUNT(*) FROM st_run WHERE phase='REJECTED'") == 1 && count(d) == c.N, "not rejected")
		mismatches := 1
		if c.Fault == "F7" {
			mismatches = 2
			assert(scalar(d, "SELECT SUM(amount) FROM st_result WHERE run_id=1") == 3830, "changed sum")
			assert(scalar(d, "SELECT COUNT(*) FROM st_result WHERE run_id=1 AND ((rnk=1 AND amount=10) OR (rnk=203 AND amount=100))") == 2, "not swapped")
		}
		assert(scalar(d, "SELECT COUNT(*) FROM st_result r JOIN st_candidate t ON r.run_id=t.run_id AND r.seq=t.seq WHERE r.run_id=1 AND r.amount<>t.amount") == mismatches, "bad corruption fixture")
		checkPay(d, false)
		return
	}
	if c.N == 0 {
		assert(pub == 0 && count(d) == 0, "nonempty")
		assert(scalar(d, "SELECT COUNT(*) FROM st_run WHERE phase='EMPTY'") == 1, "empty state")
		checkPay(d, false)
		return
	}
	assert(pub == 1, "no publication")
	assert(scalar(d, "SELECT COUNT(*) FROM st_run WHERE phase='PUBLISHED'") == 1, "phase mismatch")
	must(checkRank(d))
	checkPay(d, c.Pay)
}
func reconcile() {
	verify(db)
	v.Rows = count(db)
	v.Paid = scalar(db, "SELECT COUNT(*) FROM payout_ledger WHERE account_id>=1000000")
	v.Published = scalar(db, "SELECT active_run FROM st_publication WHERE season=1") == 1
	if c.Engine == "mysql" {
		r := openDB(true, 1)
		defer r.Close()
		must(db.QueryRow("SELECT @@global.gtid_executed").Scan(&v.GTID))
		assert(v.GTID != "", "empty GTID")
		assert(scalar(r, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?,60)", v.GTID) == 0, "GTID timeout")
		assert(scalar(r, "SELECT @@global.super_read_only") == 1, "not replica")
		verify(r)
		v.Replica = true
	}
}
func execute() {
	db = openDB(false, 2)
	defer db.Close()
	initialize()
	var stop func()
	if c.Observe {
		stop = monitor()
	}
	var e error
	logFile, e = os.Create(file("events.jsonl"))
	must(e)
	defer logFile.Close()
	t := load()
	if t != nil {
		time.Sleep(time.Duration(c.Warm+c.Base) * time.Second)
	}
	started = time.Now()
	v.Attempts = 1
	if child(1) {
		v.Attempts++
		record(map[string]any{"restart": time.Now().UTC()})
		assert(!child(2), "repeated crash")
		if c.Fault == "F5" {
			assert(v.Replay, "payment replay missing")
			v.RecoveryMS = float64(time.Since(crash).Microseconds()) / 1000
		} else {
			assert(v.AddedAfter == c.N-v.AtCrash && v.Skipped == v.AtCrash, "unexpected resume range")
		}
	}
	assert(!finish.IsZero(), "no terminal event")
	if c.Fault != "" {
		assert(v.Injected, "fault missed")
	}
	if t != nil {
		time.Sleep(time.Duration(c.Tail) * time.Second)
	}
	v.Load = t.finish(started, finish)
	if stop != nil {
		stop()
	}
	reconcile()
	if v.Load != nil {
		assert(v.Load["errors"].(int) == 0, "foreground errors; rank checked separately")
	}
	if c.Observe && c.Warm == 0 {
		probes()
		reconcile()
	}
	v.Status = "PASS"
	if c.Engine == "sqlite" {
		v.Status = "LOCAL_ONLY"
	}
}
func main() {
	if len(os.Args) < 2 {
		panic("plan/run/worker/verify")
	}
	op := os.Args[1]
	if op == "probe" {
		probe()
		return
	}
	if op == "worker" || op == "verify" {
		c.Dir = os.Args[2]
		must(json.Unmarshal(read(file("manifest.json")), &c))
		assert(c.Dir == os.Args[2] && c.Fingerprint == digest(), "stale plan")
		if op == "worker" {
			attempt, _ = strconv.Atoi(os.Args[3])
			worker()
		} else {
			db = openDB(false, 2)
			defer db.Close()
			reconcile()
			fmt.Println("reconciled", c.Engine, c.Dir)
		}
		return
	}
	f := flag.NewFlagSet(op, flag.ExitOnError)
	f.StringVar(&c.Dir, "out", "", "fresh output folder")
	f.StringVar(&c.Engine, "engine", "mysql", "mysql or sqlite")
	f.StringVar(&c.Path, "path", "C", "A/B/C")
	f.StringVar(&c.Fault, "fault", "", "F1..F7")
	f.IntVar(&c.N, "n", 203, "guilds")
	f.IntVar(&c.B, "b", 100, "chunk size")
	f.IntVar(&c.Seed, "seed", 20261230, "seed")
	f.IntVar(&c.RPS, "rps", 0, "offered requests/s")
	f.IntVar(&c.PauseMS, "pause", 0, "ms between groups of 1000 rows, after commit")
	f.IntVar(&c.Workers, "workers", 12, "connections")
	f.IntVar(&c.Warm, "warm", 0, "warm seconds")
	f.IntVar(&c.Base, "base", 0, "baseline seconds")
	f.IntVar(&c.Tail, "tail", 0, "tail seconds")
	f.BoolVar(&c.Pay, "pay", false, "check ledger")
	f.BoolVar(&c.Observe, "observe", false, "sample isolated MySQL nodes")
	allow := f.Bool("allow-lab-faults", false, "isolated trial only")
	must(f.Parse(os.Args[2:]))
	assert(!c.Observe || c.Engine == "mysql", "MySQL observation only")
	assert(c.Warm >= 0 && c.Base >= 0 && c.Tail >= 0 && c.PauseMS >= 0 && c.PauseMS <= 1000, "bad duration")
	assert(op == "run" || op == "plan", "bad command")
	assert(c.Dir != "" && filepath.Base(c.Dir) != ".", "out required")
	assert(c.N >= 0 && c.N <= 1000000 && c.B > 0 && c.Workers > 0 && c.Workers <= 64 && c.RPS >= 0 && c.RPS <= 10000, "bad size")
	assert(c.Engine == "sqlite" || c.Engine == "mysql", "engine")
	assert(c.Path == "A" || c.Path == "B" || c.Path == "C", "path")
	if c.Path == "B" && c.N > 0 {
		c.B = c.N
	}
	if c.Fault != "" {
		if c.N == 100000 {
			assert(*allow && c.Path == "C" && (c.B == 100 || c.B == 1000) && (c.Fault == "F2" || c.Fault == "F3") && !c.Pay, "invalid recovery trial")
		} else {
			assert(*allow && c.Path == "C" && c.N == 203 && c.B == 100 && len(c.Fault) == 2 && c.Fault[0] == 'F' && c.Fault[1] >= '1' && c.Fault[1] <= '7', "bad fault")
			c.Pay = true
		}
	}
	plan()
	if op == "plan" {
		return
	}
	v = result{N: c.N, B: c.B, Path: c.Path, Engine: c.Engine, Fault: c.Fault, Status: "FAIL"}
	defer func() {
		if x := recover(); x != nil {
			v.Error = fmt.Sprint(x)
			save("verdict.json", v)
			fmt.Fprintln(os.Stderr, v.Error)
			os.Exit(1)
		}
	}()
	execute()
	save("verdict.json", v)
	fmt.Printf("%s %s %s %d/%d %.2fms\n", c.Dir, c.Engine, v.Status, v.Rows, v.Paid, v.PublishMS)
}
