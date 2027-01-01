package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	_ "github.com/go-sql-driver/mysql"
	"math/rand"
	"os"
	"time"
)

var db *sql.DB
var ctx = context.Background()

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func check(b bool) {
	if !b {
		panic("invariant")
	}
}
func exec(q string, args ...any) { _, e := db.Exec(q, args...); must(e) }
func num(q string) int64         { var n int64; must(db.QueryRow(q).Scan(&n)); return n }
func counters() map[string]int64 {
	m := map[string]int64{}
	r, e := db.Query("select variable_name,variable_value from performance_schema.global_status where variable_name in ('Innodb_os_log_fsyncs','Innodb_log_waits','Innodb_os_log_written','Innodb_buffer_pool_pages_dirty','Innodb_redo_log_current_lsn','Innodb_redo_log_checkpoint_lsn','Innodb_row_lock_waits','Innodb_buffer_pool_wait_free','Innodb_data_fsyncs')")
	must(e)
	defer r.Close()
	for r.Next() {
		var k string
		var v int64
		must(r.Scan(&k, &v))
		m[k] = v
	}
	must(r.Err())
	return m
}

type Write struct {
	ID, Gid              int
	Go, Update, Dispatch int64
}
type Round struct {
	BGFinish                                int64
	Block, Index, Redo, Bin, Batch, Seconds int
	Version                                 string
	Writes                                  []Write
	Statements, Waits                       [][]any
	Counters                                []map[string]int64
	BGLag                                   []int64
	Reads, Rows                             int
}

func collect(q string) [][]any {
	r, e := db.Query(q)
	must(e)
	defer r.Close()
	names, e := r.Columns()
	must(e)
	var out [][]any
	for r.Next() {
		v := make([]string, len(names))
		ptr := make([]any, len(v))
		for i := range v {
			ptr[i] = &v[i]
		}
		must(r.Scan(ptr...))
		for i := range v {
			ptr[i] = v[i]
		}
		out = append(out, ptr)
	}
	must(r.Err())
	return out
}
func until(t time.Time, i int) {
	time.Sleep(time.Until(t.Add(time.Duration(i) * 20 * time.Millisecond)))
}
func run(b, idx, redo, bin, batch, secs int) {
	x := Round{Block: b, Index: idx, Redo: redo, Bin: bin, Batch: batch, Seconds: secs}
	must(db.QueryRow("SELECT VERSION()").Scan(&x.Version))
	exec("SET GLOBAL sync_binlog=1")
	exec("SET GLOBAL innodb_flush_log_at_trx_commit=1")
	exec("TRUNCATE st_result")
	exec("INSERT INTO st_result SELECT * FROM st_candidate")
	exec("UPDATE st_activity SET counter=0 where counter>0")
	exec(fmt.Sprintf("SET GLOBAL sync_binlog=%d", bin))
	exec(fmt.Sprintf("SET GLOBAL innodb_flush_log_at_trx_commit=%d", redo))
	check(num("select @@global.sync_binlog*10+@@global.innodb_flush_log_at_trx_commit") == int64(bin*10+redo))
	time.Sleep(2 * time.Second)
	exec("TRUNCATE performance_schema.events_statements_history_long")
	exec("TRUNCATE performance_schema.events_waits_history_long")
	const warm = 4
	n := (warm + secs) * 50
	rng := rand.New(rand.NewSource(20261230))
	expected := map[int]int{}
	result := make(chan Write, n)
	pool := make(chan *sql.Conn, 12)
	for i := 0; i < 12; i++ {
		cn, e := db.Conn(ctx)
		must(e)
		pool <- cn
	}
	start := time.Now().Add(100 * time.Millisecond)
	bg := make(chan []int64, 1)
	go func() {
		lag := []int64{}
		if batch > 0 {
			cn, e := db.Conn(ctx)
			must(e)
			defer cn.Close()
			for i := 0; i < n/2; i++ {
				until(start, 2*i)
				lag = append(lag, time.Since(start).Microseconds()-int64(i)*40000)
				lo := i*1000%100000*2 + 1
				_, e = cn.ExecContext(ctx, "BEGIN")
				must(e)
				res, e := cn.ExecContext(ctx, "INSERT INTO st_result SELECT ?,seq,gid,rnk,amount FROM st_candidate WHERE run_id=0 AND seq>=? AND seq<?", 1+i/100, lo, lo+2000)
				must(e)
				count, e := res.RowsAffected()
				must(e)
				check(count == 1000)
				_, e = cn.ExecContext(ctx, "COMMIT /*bg*/")
				must(e)
			}
		}
		if batch > 0 {
			x.BGFinish = time.Since(start).Microseconds()
		}
		bg <- lag
	}()
	monitor := make(chan []map[string]int64, 1)
	go func() {
		var ms []map[string]int64
		for i := warm; i <= warm+secs; i++ {
			until(start, i*50)
			ms = append(ms, counters())
		}
		monitor <- ms
	}()
	for base := 0; base < n; base += 100 {
		for k, a := range rng.Perm(100) {
			id := base + k
			j := rng.Intn(20000)
			if a%5 == 0 {
				j = 20000 + rng.Intn(80000)
			}
			g := j*2 + 1
			if a >= 80 {
				expected[g]++
			}
			until(start, id)
			cn := <-pool
			go func(id, g int, write bool) {
				defer func() { pool <- cn }()
				w := Write{ID: id, Gid: g, Dispatch: time.Since(start).Microseconds() - int64(id)*20000}
				if write {
					_, e := cn.ExecContext(ctx, "BEGIN")
					must(e)
					t := time.Now()
					res, e := cn.ExecContext(ctx, "UPDATE st_activity SET counter=counter+1 WHERE gid=?", g)
					must(e)
					w.Update = time.Since(t).Microseconds()
					count, e := res.RowsAffected()
					must(e)
					check(count == 1)
					q := fmt.Sprintf("COMMIT /*fg:%d*/", id)
					t = time.Now()
					_, e = cn.ExecContext(ctx, q)
					must(e)
					w.Go = time.Since(t).Microseconds()
				} else {
					var a, r int
					must(cn.QueryRowContext(ctx, "SELECT amount,rnk FROM st_result t JOIN st_publication p ON p.active_run=t.run_id WHERE p.season=0 AND t.gid=?", g).Scan(&a, &r))
					check(a == 10 && r == g)
				}
				result <- w
			}(id, g, a >= 80)
		}
	}
	for i := 0; i < n; i++ {
		w := <-result
		if w.Go > 0 {
			x.Writes = append(x.Writes, w)
		} else {
			x.Reads++
		}
	}
	x.BGLag = <-bg
	x.Counters = <-monitor
	x.Statements = collect("SELECT thread_id,event_id,timer_start,timer_end,sql_text,end_event_id FROM performance_schema.events_statements_history_long WHERE event_name='statement/sql/commit' AND sql_text LIKE 'COMMIT /*%' ORDER BY timer_start")
	x.Waits = collect("SELECT thread_id,timer_start,timer_end,event_name,operation,event_id,IFNULL(nesting_event_id,0),IFNULL(nesting_event_type,'NONE') FROM performance_schema.events_waits_history_long WHERE operation='sync' OR (event_name LIKE 'wait/%' AND timer_wait>=100000000) ORDER BY timer_start")
	check(num("SELECT count(*) FROM performance_schema.events_waits_history_long") < 200000)
	for i := 0; i < 12; i++ {
		must((<-pool).Close())
	}
	r, e := db.Query("SELECT gid,counter FROM st_activity WHERE counter>0")
	must(e)
	for r.Next() {
		var g, c int
		must(r.Scan(&g, &c))
		check(expected[g] == c)
		delete(expected, g)
	}
	must(r.Err())
	r.Close()
	check(len(expected) == 0)
	x.Rows = int(num("SELECT COUNT(*) FROM st_result WHERE run_id>0"))
	check(x.Rows == len(x.BGLag)*1000)

	check(len(x.Statements) == len(x.Writes)+len(x.BGLag))
	fmt.Fprintln(os.Stderr, b, idx, redo, bin, batch, len(x.Statements), len(x.Waits), x.Rows)
	must(json.NewEncoder(os.Stdout).Encode(x))
}

func main() {
	var e error
	db, e = sql.Open("mysql", "root@unix(/var/run/mysqld/mysqld.sock)/ops_lab?interpolateParams=true&readTimeout=30s&writeTimeout=10s")
	must(e)
	defer db.Close()
	db.SetMaxIdleConns(20)
	check(num("SELECT marker FROM commit_sandbox") == 3701 && num("SELECT @@skip_networking AND @@log_bin AND @@gtid_mode='ON' AND @@transaction_isolation='REPEATABLE-READ' AND @@innodb_buffer_pool_size=134217728") == 1)
	exec("SET SESSION cte_max_recursion_depth=100001")
	exec("INSERT INTO st_candidate WITH RECURSIVE t AS (SELECT 1 AS i UNION ALL SELECT i+2 FROM t WHERE i<199999) SELECT 0,i,i,i,10 FROM t")
	exec("INSERT INTO st_activity SELECT gid,0 FROM st_candidate")
	exec("INSERT INTO st_publication VALUES(0,0)")
	exec("UPDATE performance_schema.setup_instruments SET enabled='NO' WHERE name LIKE 'wait/%'")
	exec("UPDATE performance_schema.setup_instruments SET enabled='YES',timed='YES' WHERE name IN ('wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file') OR name LIKE 'wait/synch/cond/sql/%' OR name LIKE 'wait/synch/cond/innodb/%'")
	exec("UPDATE performance_schema.setup_consumers SET enabled='YES' WHERE name IN ('events_waits_current','events_waits_history_long','events_statements_current','events_statements_history_long')")
	if len(os.Args) > 1 {
		run(0, 0, 1, 1, 1, 6)
		return
	}
	for b := 0; b < 4; b++ {
		for i, k := range [][]int{{0, 1, 3, 2}, {1, 2, 0, 3}, {2, 3, 1, 0}, {3, 0, 2, 1}}[b] {
			for j := 0; j < 2; j++ {
				run(b, i*2+j, 1+k/2, 1-k%2, (b+i+j)%2, 20)
			}
		}
	}
}
