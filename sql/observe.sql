USE ops_lab;
SELECT VERSION(),@@innodb_flush_log_at_trx_commit,@@sync_binlog,@@transaction_isolation,@@innodb_buffer_pool_size;
SELECT VARIABLE_NAME,VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME IN ('Innodb_log_waits','Innodb_os_log_written','Innodb_redo_log_current_lsn','Innodb_redo_log_checkpoint_lsn','Innodb_redo_log_flushed_to_disk_lsn','Innodb_buffer_pool_pages_dirty','Innodb_buffer_pool_pages_total','Innodb_buffer_pool_wait_free','Innodb_row_lock_waits','Innodb_deadlocks');
EXPLAIN ANALYZE SELECT gid,ROW_NUMBER() OVER(ORDER BY gid) AS seq, ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input;
SELECT run_id,phase FROM st_run;
SELECT COUNT(*),SUM(done) FROM st_chunk;
