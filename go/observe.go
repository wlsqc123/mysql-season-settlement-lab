package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Capture outside settlement's pool. A missing observation invalidates Diagnose.
func snapshot(d *sql.DB, query string) map[string]string {
	rows, err := d.Query(query)
	must(err)
	defer rows.Close()
	m := map[string]string{}
	for rows.Next() {
		var k, v string
		must(rows.Scan(&k, &v))
		m[k] = v
	}
	must(rows.Err())
	return m
}
func monitor() func() {
	primary := openDB(false, 1)
	replica := openDB(true, 1)
	f, e := os.Create(file("samples.jsonl"))
	must(e)
	enc := json.NewEncoder(f)
	capture := func() {
		start := time.Now()
		m := snapshot(primary, "SELECT VARIABLE_NAME,VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME IN ('Innodb_buffer_pool_reads','Innodb_buffer_pool_read_requests','Innodb_buffer_pool_pages_total','Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_pages_flushed','Innodb_buffer_pool_wait_free','Innodb_log_waits','Innodb_os_log_written','Innodb_redo_log_current_lsn','Innodb_redo_log_checkpoint_lsn','Innodb_redo_log_flushed_to_disk_lsn','Innodb_row_lock_waits','Innodb_deadlocks','Innodb_data_fsyncs','Binlog_cache_disk_use','Threads_running')")
		var source, applied string
		must(primary.QueryRow("SELECT @@GLOBAL.gtid_executed").Scan(&source))
		m["source_gtid"] = source
		m["row_waits"] = fmt.Sprint(scalar(primary, "SELECT COUNT(*) FROM performance_schema.data_lock_waits"))
		r := snapshot(replica, "SELECT 'received',RECEIVED_TRANSACTION_SET FROM performance_schema.replication_connection_status WHERE CHANNEL_NAME=''")
		must(replica.QueryRow("SELECT @@GLOBAL.gtid_executed").Scan(&applied))
		r["applied"] = applied
		assert(len(m) > 3 && len(r) == 2, "missing telemetry")
		must(enc.Encode(map[string]any{"utc": start.UTC(), "primary": m, "replica": r, "elapsed_us": time.Since(start).Microseconds()}))
	}
	capture()
	stop := make(chan struct{})
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				capture()
			case <-stop:
				capture()
				return
			}
		}
	}()
	return func() {
		close(stop)
		err := <-done
		f.Close()
		primary.Close()
		replica.Close()
		if err != nil {
			panic(err)
		}
	}
}
