package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/go-sql-driver/mysql"
	"os"
	"time"
)

// Separate sessions and disposable keys. Only run outside the timed interval.
func probes() {
	d := openDB(false, 4)
	defer d.Close()
	f, e := os.Create(file("visibility-locks.jsonl"))
	must(e)
	defer f.Close()
	log := json.NewEncoder(f)
	writer, e := d.Conn(ctx)
	must(e)
	defer writer.Close()
	reader, e := d.Conn(ctx)
	must(e)
	defer reader.Close()
	execB := func(q string) { _, e := writer.ExecContext(ctx, q); must(e) }
	execB("INSERT INTO st_activity VALUES(-1,0)")
	for _, iso := range []sql.IsolationLevel{sql.LevelDefault, sql.LevelReadCommitted, sql.LevelRepeatableRead} {
		execB("UPDATE st_activity SET counter=0 WHERE gid=-1")
		var tx *sql.Tx
		if iso != sql.LevelDefault {
			tx, e = d.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
			must(e)
			defer tx.Rollback()
		}
		read := func() int {
			var x int
			q := "SELECT counter FROM st_activity WHERE gid=-1"
			if tx != nil {
				must(tx.QueryRow(q).Scan(&x))
			} else {
				must(reader.QueryRowContext(ctx, q).Scan(&x))
			}
			return x
		}
		assert(read() == 0, "initial read")
		begin := time.Now()
		for i := 1; i <= 40; i++ {
			time.Sleep(time.Until(begin.Add(time.Duration(i) * time.Second)))
			if i <= 30 {
				execB("UPDATE st_activity SET counter=counter+1 WHERE gid=-1")
			}
			var now int
			must(reader.QueryRowContext(ctx, "SELECT counter FROM st_activity WHERE gid=-1").Scan(&now))
			seen := read()
			want := i
			if want > 30 {
				want = 30
			}
			assert(now == want, "writer")
			if iso == sql.LevelRepeatableRead {
				want = 0
			}
			assert(seen == want, "visibility")
			must(log.Encode(map[string]any{"iso": iso.String(), "second": i, "seen": seen, "latest": now, "utc": time.Now().UTC()}))
		}
		if tx != nil {
			must(tx.Commit())
		}
		assert(scalar(d, "SELECT counter FROM st_activity WHERE gid=-1") == 30, "post commit")
	}
	execB("DELETE FROM st_activity WHERE gid=-1")
	execB("CREATE TABLE st_lock_probe(id BIGINT PRIMARY KEY,v INT NOT NULL) ENGINE=InnoDB")
	execB("INSERT INTO st_lock_probe VALUES(10,0),(20,0),(30,0)")
	execB("SET SESSION innodb_lock_wait_timeout=2")
	for _, iso := range []sql.IsolationLevel{sql.LevelRepeatableRead, sql.LevelReadCommitted} {
		for _, p := range []struct {
			a, b    string
			blocked bool
		}{
			{"SELECT v FROM st_lock_probe WHERE id=20", "UPDATE st_lock_probe SET v=1 WHERE id=20", false},
			{"SELECT v FROM st_lock_probe WHERE id=20 FOR UPDATE", "UPDATE st_lock_probe SET v=1 WHERE id=20", true},
			{"SELECT id FROM st_lock_probe WHERE id=15 FOR UPDATE", "INSERT INTO st_lock_probe VALUES(15,1)", iso == sql.LevelRepeatableRead},
		} {
			a, e := d.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
			must(e)
			defer a.Rollback()
			rows, e := a.Query(p.a)
			must(e)
			for rows.Next() {
			}
			must(rows.Err())
			must(rows.Close())
			b, e := writer.BeginTx(ctx, &sql.TxOptions{Isolation: iso})
			must(e)
			defer b.Rollback()
			ch := make(chan error, 1)
			go func() { _, e := b.Exec(p.b); ch <- e }()
			time.Sleep(200 * time.Millisecond)
			waits := scalar(d, "SELECT COUNT(*) FROM performance_schema.data_lock_waits")
			e = <-ch
			var me *mysql.MySQLError
			timeout := errors.As(e, &me) && me.Number == 1205
			must(log.Encode(map[string]any{"iso": iso.String(), "a": p.a, "b": p.b, "waits": waits, "timeout": timeout}))
			must(b.Rollback())
			must(a.Rollback())
			assert((p.blocked && timeout && waits > 0) || (!p.blocked && e == nil), "lock outcome")
		}
	}
}
