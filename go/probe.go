package main

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

func probe() {
	assert(len(os.Args) == 5 && os.Getenv("SETTLE_TRACE") == "split", "invalid probe")
	b, err := strconv.Atoi(os.Args[3])
	must(err)
	pause, err := strconv.Atoi(os.Args[4])
	must(err)
	assert((pause == 0 && (b == 0 || b == 100 || b == 1000)) || (pause == 180 && b == 1000), "invalid batch")
	c = config{Dir: os.Args[2], Engine: "mysql", Path: "C", N: 100000, B: 1000, Seed: 20261230, RPS: 50, Workers: 12, Warm: 6, Tail: 2}
	plan()
	db = openDB(false, 1)
	defer db.Close()
	initialize()
	rep := openDB(true, 1)
	defer rep.Close()
	syncDB := func() {
		var g string
		must(db.QueryRow("SELECT @@GLOBAL.gtid_executed").Scan(&g))
		assert(scalar(rep, "SELECT WAIT_FOR_EXECUTED_GTID_SET(?,60)", g) == 0, "GTID")
	}
	syncDB()
	bg := scalar(db, "SELECT PS_CURRENT_THREAD_ID()")
	before := snapshot(db, "SELECT EVENT_NAME,CONCAT(COUNT_MISC,',',SUM_TIMER_MISC,',',COUNT_WRITE,',',SUM_TIMER_WRITE) FROM performance_schema.file_summary_by_event_name WHERE EVENT_NAME IN ('wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file')")
	save("before.json", before)
	stop := monitor()
	t := load()
	start := t.start.Add(6 * time.Second)
	end := start.Add(60 * time.Second)
	n := 0
	for b > 0 && time.Now().Before(end) {
		tx, e := db.Begin()
		must(e)
		lo := n*b%100000*2 + 1
		res, e := tx.Exec("INSERT INTO st_result SELECT ?,seq,gid,rnk,amount FROM st_candidate WHERE run_id=0 AND seq>=? AND seq<?", 1+n*b/100000, lo, lo+2*b)
		must(e)
		m, e := res.RowsAffected()
		must(e)
		assert(int(m) == b, "batch")
		must(tx.Commit())
		n++
		if pause > 0 {
			time.Sleep(time.Duration(pause) * time.Millisecond)
		}
	}
	time.Sleep(time.Until(end.Add(time.Second)))
	info := t.finish(start, end)
	stop()
	assert(info["errors"].(int) == 0, "load errors")
	after := snapshot(db, "SELECT EVENT_NAME,CONCAT(COUNT_MISC,',',SUM_TIMER_MISC,',',COUNT_WRITE,',',SUM_TIMER_WRITE) FROM performance_schema.file_summary_by_event_name WHERE EVENT_NAME IN ('wait/io/file/sql/binlog','wait/io/file/innodb/innodb_log_file')")
	save("after.json", after)
	syncDB()
	for _, node := range []bool{false, true} {
		conn := db
		if node {
			conn = rep
		}
		assert(scalar(conn, "SELECT COUNT(*) FROM st_result WHERE run_id>0") == b*n, "rows")
		assert(scalar(conn, "SELECT SUM(counter) FROM st_activity") == info["warm_1_n"].(int)+info["run_1_n"].(int)+info["tail_1_n"].(int), "writes")
	}
	save("probe.json", map[string]any{"bg": bg, "batch": b, "pause": pause, "chunks": n, "start": start.UTC(), "end": end.UTC()})
	fmt.Println(c.Dir, b, n, info["run_1_n"], "PASS")
}
