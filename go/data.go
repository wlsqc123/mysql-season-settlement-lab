package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type config struct {
	Observe                                    bool
	PauseMS                                    int
	Dir, Engine, Path, Fault                   string
	N, B, Seed, RPS, Workers, Warm, Base, Tail int
	Pay                                        bool
	Fingerprint                                string
}

var c config
var db *sql.DB
var ctx = context.Background()

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func assert(ok bool, msg string) {
	if !ok {
		panic(msg)
	}
}
func file(name string) string { return filepath.Join(c.Dir, name) }
func read(name string) []byte { b, e := os.ReadFile(name); must(e); return b }
func save(name string, v any) {
	b, e := json.MarshalIndent(v, "", "  ")
	must(e)
	must(os.WriteFile(file(name), b, 0600))
}
func digest() string {
	h := sha256.New()
	if c.PauseMS > 0 {
		fmt.Fprintf(h, "pause=%d/", c.PauseMS)
	}
	fmt.Fprintf(h, "%d/%d/%s/%d/v1", c.N, c.B, c.Path, c.Seed)
	for _, n := range []string{"input.csv", "expected.csv", "plan.csv"} {
		h.Write(read(file(n)))
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}
func openDB(rep bool, size int) *sql.DB {
	var d *sql.DB
	var e error
	if c.Engine == "sqlite" {
		d, e = sql.Open("localcheck", file("local.db"))
	} else {
		port := os.Getenv("SETTLE_PRIMARY")
		if rep {
			port = os.Getenv("SETTLE_REPLICA")
		}
		_, err := strconv.ParseUint(port, 10, 16)
		must(err)
		cfg := mysql.NewConfig()
		cfg.Net = "tcp"
		cfg.Addr = "127.0.0.1:" + port
		cfg.User = "ops_lab"
		if rep {
			cfg.User = "settle_reader"
		}
		cfg.Passwd = os.Getenv("LAB_MYSQL_PASSWORD")
		cfg.DBName = "ops_lab"
		cfg.Timeout = 5 * time.Second
		cfg.ReadTimeout = 65 * time.Second
		cfg.WriteTimeout = 10 * time.Second
		assert(len(cfg.Passwd) > 16, "isolated lab required")
		d, e = sql.Open("mysql", cfg.FormatDSN())
	}
	must(e)
	d.SetMaxOpenConns(size)
	d.SetMaxIdleConns(size)
	must(d.Ping())
	return d
}
func scalar(d *sql.DB, q string, args ...any) int {
	var n int
	must(d.QueryRow(q, args...).Scan(&n))
	return n
}
func run(q string, args ...any) { _, e := db.Exec(q, args...); must(e) }
func ints(f string) [][]int {
	r := csv.NewReader(strings.NewReader(string(read(file(f)))))
	a, e := r.ReadAll()
	must(e)
	out := make([][]int, len(a))
	for i, l := range a {
		for _, s := range l {
			v, e := strconv.Atoi(s)
			must(e)
			out[i] = append(out[i], v)
		}
	}
	return out
}
func initialize() {
	if c.Engine == "sqlite" {
		run("PRAGMA journal_mode=WAL")
		run("CREATE TABLE accounts(account_id INTEGER PRIMARY KEY,balance INTEGER NOT NULL)")
		run("CREATE TABLE payout_requests(request_id TEXT PRIMARY KEY,account_id INTEGER,amount INTEGER)")
		run("CREATE TABLE payout_ledger(request_id TEXT PRIMARY KEY,account_id INTEGER,delta INTEGER)")
	} else {
		var token string
		must(db.QueryRow("SELECT token FROM settlement_guard").Scan(&token))
		assert(token == os.Getenv("SETTLE_TOKEN") && len(token) > 16, "wrong lab")
		// Every trial has an isolated Compose volume and starts with no st_* tables.
		assert(scalar(db, "SELECT COUNT(*) FROM accounts WHERE account_id>=1000000") == 0, "fixture not empty")
	}
	for _, q := range strings.Split(string(read("sql/schema.sql")), ";") {
		if strings.TrimSpace(q) != "" {
			run(q)
		}
	}
	run("INSERT INTO st_run VALUES(1,?,'READY')", c.Fingerprint)
	run("INSERT INTO st_publication VALUES (1,0),(0,0)")
	rows := ints("input.csv")
	assert(len(rows) == c.N, "input rows")
	var part []string
	for i, r := range rows {
		part = append(part, fmt.Sprintf("(%d,%d,%d)", r[0], r[1], r[2]))
		if len(part) == 500 || i == len(rows)-1 {
			run("INSERT INTO st_input VALUES " + strings.Join(part, ","))
			part = nil
		}
	}
	run("INSERT INTO st_activity SELECT gid,0 FROM st_input")
	if c.Pay {
		run("INSERT INTO accounts(account_id,balance) SELECT 1000000+gid,1000 FROM st_input")
	}
	// A stable previous season is used for independent foreground reads.
	for _, t := range []string{"st_candidate", "st_result"} {
		run("INSERT INTO " + t + " SELECT 0,gid,gid,gid,10 FROM st_input")
	}
	if c.Path != "A" {
		for k, lo := 0, 1; lo <= c.N; k, lo = k+1, lo+c.B {
			hi := lo + c.B - 1
			if hi > c.N {
				hi = c.N
			}
			part = append(part, fmt.Sprintf("(%d,%d,%d)", k, lo, hi))
			if len(part) == 500 || hi == c.N {
				run("INSERT INTO st_chunk(k,lo,hi) VALUES " + strings.Join(part, ","))
				part = nil
			}
		}
	}
}
func plan() {
	must(os.Mkdir(c.Dir, 0700))
	cmd := exec.Command("python", "src/seed.py", c.Dir, fmt.Sprint(c.N), fmt.Sprint(c.Seed))
	cmd.Stderr = os.Stderr
	must(cmd.Run())
	makePlan()
	c.Fingerprint = digest()
	save("manifest.json", c)
}
func table() string {
	if c.Path == "A" {
		return "st_candidate"
	}
	return "st_result"
}
func checkRank(d *sql.DB) error {
	rows, e := d.Query("SELECT gid,rnk,amount FROM " + table() + " WHERE run_id=1 ORDER BY gid")
	if e != nil {
		return e
	}
	defer rows.Close()
	want := ints("expected.csv")
	i := 0
	for rows.Next() {
		var g, r, a int
		if e = rows.Scan(&g, &r, &a); e != nil {
			return e
		}
		if i >= len(want) || want[i][0] != g || want[i][1] != r || want[i][2] != a {
			return fmt.Errorf("rank mismatch at %d", g)
		}
		i++
	}
	if e = rows.Err(); e != nil {
		return e
	}
	if i != c.N || i != len(want) {
		return fmt.Errorf("row count %d", i)
	}
	if c.Path != "A" {
		rows.Close()
		if scalar(d, "SELECT COUNT(*) FROM st_chunk WHERE done=hi-lo+1") != (c.N+c.B-1)/c.B || scalar(d, "SELECT COALESCE(SUM(done),0) FROM st_chunk") != c.N {
			return fmt.Errorf("incomplete chunks")
		}
	}
	return nil
}
func req(g int) string { return fmt.Sprintf("S:1:G:%d:R:1", g) }
func checkPay(d *sql.DB, paid bool) {
	n := 0
	if paid {
		n = c.N
	}
	for _, q := range []string{"st_claim", "payout_requests", "payout_ledger"} {
		assert(scalar(d, "SELECT COUNT(*) FROM "+q+" WHERE account_id>=1000000") == n, "count "+q)
	}
	if !paid {
		return
	}
	rows, e := d.Query("SELECT a.account_id,a.balance,r.request_id,r.amount,l.delta,c.amount FROM accounts a JOIN payout_requests r ON a.account_id=r.account_id JOIN payout_ledger l ON l.request_id=r.request_id AND l.account_id=r.account_id JOIN st_claim c ON c.request_id=r.request_id AND c.account_id=a.account_id WHERE a.account_id>=1000000 ORDER BY a.account_id")
	must(e)
	defer rows.Close()
	i := 0
	want := ints("expected.csv")
	for rows.Next() {
		var id, b, amt, delta, claim int
		var key string
		must(rows.Scan(&id, &b, &key, &amt, &delta, &claim))
		w := want[i]
		assert(id == 1000000+w[0] && key == req(w[0]) && amt == w[2] && delta == amt && claim == amt && b == 1000+amt, "ledger mismatch")
		i++
	}
	must(rows.Err())
	assert(i == n, "paid rows")
}
