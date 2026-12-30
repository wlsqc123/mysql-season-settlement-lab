USE ops_lab;
-- Run on a disposable trial after the timed workload.
ANALYZE TABLE st_input;
EXPLAIN ANALYZE SELECT gid,ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input;
EXPLAIN FORMAT=JSON SELECT gid,ROW_NUMBER() OVER(ORDER BY gid) AS seq,ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input;
CREATE INDEX st_score ON st_input(score DESC,reached,gid);
ANALYZE TABLE st_input;
EXPLAIN FORMAT=JSON SELECT gid,ROW_NUMBER() OVER(ORDER BY gid) AS seq,ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input;
EXPLAIN ANALYZE SELECT gid,ROW_NUMBER() OVER(ORDER BY gid) AS seq,ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input;
SELECT COUNT(*) AS mismatches FROM (SELECT gid,ROW_NUMBER() OVER(ORDER BY gid) AS seq,ROW_NUMBER() OVER(ORDER BY score DESC,reached,gid) AS rn FROM st_input) s LEFT JOIN st_candidate c ON c.run_id=1 AND s.gid=c.gid WHERE c.gid IS NULL OR s.seq<>c.seq OR s.rn<>c.rnk;
SELECT DIGEST_TEXT,COUNT_STAR,SUM_ROWS_EXAMINED,SUM_ROWS_AFFECTED,SUM_SORT_ROWS,SUM_CREATED_TMP_TABLES,SUM_CREATED_TMP_DISK_TABLES FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME='ops_lab' ORDER BY SUM_TIMER_WAIT DESC LIMIT 20;
