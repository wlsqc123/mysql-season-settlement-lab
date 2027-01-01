package main

import "fmt"

// Contrast a raw second-statement timeout with apply_payout's EXIT HANDLER.
// A prior uncommitted credit must not survive an explicit rollback.
func boundary() {
	a, b := workers[0], workers[1]
	must(exec(a, "SET SESSION innodb_lock_wait_timeout=1"))
	for i := 1; i <= 3; i++ {
		prefix := fmt.Sprintf("boundary-%d-", i)
		must(exec(b, "START TRANSACTION"))
		must(lock(b, 2))
		must(exec(a, "START TRANSACTION"))
		must(one(a, prefix+"1", 1))
		raw := code(lock(a, 2))
		require(raw == 1205)
		active := scalar(a, "SELECT COUNT(*) FROM performance_schema.events_transactions_current WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND STATE='ACTIVE' AND AUTOCOMMIT='NO'")
		q := "SELECT COUNT(*) FROM payout_ledger WHERE request_id='" + prefix + "1'"
		self, external := scalar(a, q), scalar(observer, q)
		require(active == "1" && self == "1" && external == "0")
		must(exec(a, "ROLLBACK"))
		require(scalar(a, q) == "0")
		_, err := apply(a, prefix+"2", 2, 12)
		require(code(err) == 1205)
		after := scalar(a, "SELECT COUNT(*) FROM performance_schema.events_transactions_current WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND STATE='ACTIVE' AND AUTOCOMMIT='NO'")
		require(after == "0")
		must(exec(b, "ROLLBACK"))
		must(pair(a, prefix, 1))
		s, e := apply(b, prefix+"1", 1, 11)
		must(e)
		require(s == "REPLAYED")
		s2, e := apply(b, prefix+"2", 2, 12)
		must(e)
		require(s2 == "REPLAYED")
		emit(record{"type": "boundary", "round": i, "raw_error": raw, "handler_error": code(err), "active_after_raw": active, "own_rows": self, "external_rows": external, "active_after_handler": after, "replays": []string{s, s2}})
		verify(prefix)
	}
}
