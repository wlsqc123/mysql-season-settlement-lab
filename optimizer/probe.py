"""Isolate index availability and ordering preference with identical rows."""

import json

import run as lab


def probe():
    lab.prepare()
    sql = lab.sql
    sql("ALTER TABLE ledger ADD INDEX idx_eq(" + lab.INDEX["idx_eq"] + ") INVISIBLE")
    sql("ANALYZE TABLE ledger")
    lab.meta["switch"] = sql("SELECT @@optimizer_switch")[0]
    sql("SET SESSION optimizer_trace_max_mem_size=1048576")
    traces = {}
    for phase, alter, setting in [
        ("base_only", "", "on"),
        ("both", "VISIBLE", "on"),
        ("order_off", "", "off"),
        ("restored", "", "on"),
        ("rollback", "INVISIBLE", "on"),
    ]:
        if alter:
            sql("ALTER TABLE ledger ALTER INDEX idx_eq " + alter)
        sql("SET SESSION optimizer_switch='prefer_ordering_index=" + setting + "'")
        tasks = [(a, "", f) for a in lab.CASES for f in [True, False]]
        if phase == "both":
            tasks.extend((a, "ignore_eq", False) for a in lab.CASES)
        for a in [1, 3]:
            stmt = lab.query(a, "", False)
            sql("SET SESSION optimizer_trace='enabled=on'")
            result = sql(
                stmt
                + "; SELECT TRACE FROM information_schema.OPTIMIZER_TRACE WHERE MISSING_BYTES_BEYOND_MAX_MEM_SIZE=0"
            )
            assert result[:20] == lab.expected(a, False)
            raw = "\n".join(result[20:])
            assert "ledger_id" in raw and "END_RECORD" not in raw
            sql("SET SESSION optimizer_trace='enabled=off'")
            traces[f"{phase}-{a}"] = json.loads(raw)
        lab.reads(phase, tasks, 10)
    (lab.OUT / "env.json").write_text(json.dumps(lab.meta, indent=1) + "\n")
    (lab.OUT / "trace.json").write_text(json.dumps(traces, indent=1) + "\n")
    print("PASS", len(lab.samples), len(lab.plans))


if __name__ == "__main__":
    lab.main(probe)
