package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"os"
	"time"
)

type Event struct {
	Phase            string
	K, Rows, Attempt int
	ElapsedUS        int64
	UTC              string
}

var attempt int
var enc = json.NewEncoder(os.Stdout)

func event(phase string, k, rows int, t time.Time) {
	must(enc.Encode(Event{phase, k, rows, attempt, time.Since(t).Microseconds(), time.Now().UTC().Format(time.RFC3339Nano)}))
}
func barrier(f string, k int) {
	if attempt != 1 || c.Fault != f {
		return
	}
	event(f, k, 0, time.Now())
	var reply string
	_, e := fmt.Scanln(&reply)
	must(e)
	assert(reply == "continue", "bad control")
}
func chunk(k int) error {
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	q := "SELECT lo,hi,done FROM st_chunk WHERE k=?"
	if c.Engine == "mysql" {
		q += " FOR UPDATE"
	}
	var l, h, n int
	if e = tx.QueryRow(q, k).Scan(&l, &h, &n); e != nil {
		return e
	}
	if n != 0 {
		assert(n == h-l+1, "damaged completion")
		event("skip", k, n, time.Now())
		return tx.Commit()
	}
	start := time.Now()
	r, e := tx.Exec("INSERT INTO st_result SELECT * FROM st_candidate WHERE run_id=1 AND seq BETWEEN ? AND ? ORDER BY seq", l, h)
	if e != nil {
		return e
	}
	m, e := r.RowsAffected()
	if e != nil {
		return e
	}
	assert(int(m) == h-l+1, "partial insert")
	if k == targetChunk(c.N, c.B) {
		barrier("F1", k)
	}
	r, e = tx.Exec("UPDATE st_chunk SET done=? WHERE k=? AND done=0", m, k)
	if e != nil {
		return e
	}
	a, e := r.RowsAffected()
	if e != nil {
		return e
	}
	assert(a == 1, "marker race")
	if k == targetChunk(c.N, c.B) {
		barrier("F2", k)
	}
	commit := time.Now()
	if e = tx.Commit(); e != nil {
		return fmt.Errorf("unknown commit: %w", e)
	}
	if k == targetChunk(c.N, c.B) {
		barrier("F3", k)
	}
	event("commit", k, int(m), commit)
	event("chunk", k, int(m), start)
	return nil
}
func apply(g, amt int) (string, error) {
	id := 1000000 + g
	key := req(g)
	if c.Engine == "mysql" {
		conn, e := db.Conn(ctx)
		if e != nil {
			return "", e
		}
		defer conn.Close()
		if _, e = conn.ExecContext(ctx, "SET @result=NULL"); e != nil {
			return "", e
		}
		if _, e = conn.ExecContext(ctx, "CALL apply_payout(?,?,?,@result)", key, id, amt); e != nil {
			return "", e
		}
		var s string
		e = conn.QueryRowContext(ctx, "SELECT @result").Scan(&s)
		return s, e
	}
	tx, e := db.Begin()
	if e != nil {
		return "", e
	}
	defer tx.Rollback()
	var old, amount int
	e = tx.QueryRow("SELECT account_id,amount FROM payout_requests WHERE request_id=?", key).Scan(&old, &amount)
	if e == nil {
		if old != id || amount != amt {
			return "", errors.New("request conflict")
		}
		return "REPLAYED", tx.Commit()
	}
	if e != sql.ErrNoRows {
		return "", e
	}
	if _, e = tx.Exec("INSERT INTO payout_requests VALUES(?,?,?)", key, id, amt); e != nil {
		return "", e
	}
	if _, e = tx.Exec("UPDATE accounts SET balance=balance+? WHERE account_id=?", amt, id); e != nil {
		return "", e
	}
	if _, e = tx.Exec("INSERT INTO payout_ledger VALUES(?,?,?)", key, id, amt); e != nil {
		return "", e
	}
	return "APPLIED", tx.Commit()
}
func pay() {
	assert(scalar(db, "SELECT active_run FROM st_publication WHERE season=1") == 1, "unpublished")
	if scalar(db, "SELECT COUNT(*) FROM st_claim") == 0 {
		run("INSERT INTO st_claim SELECT " + keySQL() + ",1000000+gid,amount FROM " + table() + " WHERE run_id=1")
	}
	rows, err := db.Query("SELECT account_id-1000000,amount FROM st_claim ORDER BY account_id")
	must(err)
	var in [][3]int
	for rows.Next() {
		var w [3]int
		must(rows.Scan(&w[0], &w[2]))
		in = append(in, w)
	}
	must(rows.Err())
	must(rows.Close())
	assert(len(in) == c.N, "claims missing")
	for i, w := range in {
		a, e := apply(w[0], w[2])
		must(e)
		if i == 0 {
			barrier("F5", 0)
			event(a, 0, 1, time.Now())
			a, e = apply(w[0], w[2])
			must(e)
			assert(a == "REPLAYED", "duplicate payment")
			_, e = apply(w[0], w[2]+1)
			if c.Engine == "mysql" {
				var m *mysql.MySQLError
				assert(errors.As(e, &m) && m.Number == 1644 && m.Message == "Request ID already used with different payout details", "expected payout conflict")
			} else {
				assert(e != nil && e.Error() == "request conflict", "conflicting payment accepted")
			}
		}
	}
}
func keySQL() string {
	if c.Engine == "mysql" {
		return "CONCAT('S:1:G:',gid,':R:1')"
	}
	return "'S:1:G:'||gid||':R:1'"
}

const candidate = "SELECT 1,seq,gid,rn,CASE WHEN rn*10<=? THEN 100 ELSE 10 END FROM (SELECT gid,ROW_NUMBER() OVER(ORDER BY gid) AS seq,ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input) AS ranked"

func worker() {
	db = openDB(false, 1)
	defer db.Close()
	assert(scalar(db, "SELECT COUNT(*) FROM st_run WHERE run_id=1 AND fingerprint=?", c.Fingerprint) == 1, "different input")
	if c.N == 0 {
		run("UPDATE st_run SET phase='EMPTY'")
		event("empty", 0, 0, time.Now())
		return
	}
	if scalar(db, "SELECT active_run FROM st_publication WHERE season=1") == 0 {
		if scalar(db, "SELECT COUNT(*) FROM st_candidate WHERE run_id=1") == 0 {
			start := time.Now()
			run("INSERT INTO st_candidate "+candidate, c.N)
			event("prepared", 0, c.N, start)
		}
		run("UPDATE st_run SET phase='WRITING'")
		if c.Path != "A" {
			for k := 0; k*c.B < c.N; k++ {
				if c.PauseMS > 0 && k > 0 && k*c.B/1000 > (k-1)*c.B/1000 {
					time.Sleep(time.Duration(c.PauseMS) * time.Millisecond)
				}
				for retries := 0; ; retries++ {
					e := chunk(k)
					if e == nil {
						break
					}
					var m *mysql.MySQLError
					retry := errors.As(e, &m) && (m.Number == 1213 || m.Number == 1205)
					if retries >= 3 || (!retry && !errors.Is(e, mysql.ErrInvalidConn) && !isUnknown(e)) {
						panic(e)
					}
					event("retry", k, retries, time.Now())
					time.Sleep(50 * time.Millisecond << retries)
				}
			}
		}
		barrier("F6", 0)
		barrier("F7", 0)
		if e := checkRank(db); e != nil {
			run("UPDATE st_run SET phase='REJECTED'")
			event("rejected", 0, 0, time.Now())
			return
		}
		run("UPDATE st_run SET phase='VERIFIED'")
		barrier("F4", 0)
		tx, e := db.Begin()
		must(e)
		defer tx.Rollback()
		r, e := tx.Exec("UPDATE st_publication SET active_run=1 WHERE season=1 AND active_run=0 AND EXISTS (SELECT 1 FROM st_run WHERE phase='VERIFIED')")
		must(e)
		n, e := r.RowsAffected()
		must(e)
		assert(n == 1, "publication conflict")
		_, e = tx.Exec("UPDATE st_run SET phase='PUBLISHED'")
		must(e)
		must(tx.Commit())
		event("published", 0, c.N, time.Now())
	}
	if c.Pay {
		pay()
	}
}
func isUnknown(e error) bool { return len(e.Error()) >= 15 && e.Error()[:15] == "unknown commit:" }
