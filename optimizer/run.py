"""Standalone, networkless MySQL lab. No host DB parameters."""

import csv
import json
import random
import subprocess as sp
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "evidence" / ("skew-" + time.strftime("%Y%m%d-%H%M%S"))
IMAGE = "mysql@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902"
rng = random.Random(731)
CASES = {1: "uniform", 2: "recent", 3: "old", 4: "small"}
INDEX = {
    "base": "account_id,created_at,ledger_id",
    "idx_tail": "account_id,created_at,ledger_id,delta",
    "idx_eq": "account_id,delta,created_at,ledger_id",
}
KINDS = ["base", "idx_tail", "idx_eq", "both"]
COLUMNS = "ledger_id BIGINT PRIMARY KEY,account_id BIGINT,delta BIGINT,created_at DATETIME,pad CHAR(48)"
ORDER = " ORDER BY created_at DESC,ledger_id DESC LIMIT 20"


def docker(*args):
    return sp.check_output(["docker", *args], text=True).strip()


def sql(stmt):
    cli.stdin.write(stmt.rstrip(";") + ";\nSELECT 'END_RECORD';\n")
    cli.stdin.flush()
    rows = []
    for line in cli.stdout:
        if line.rstrip() == "END_RECORD":
            return rows
        rows.append(line.rstrip("\n"))
    raise RuntimeError(stmt[:300])


def save(file, rows):
    with (OUT / file).open("w", newline="", encoding="utf8") as out:
        w = csv.DictWriter(out, fieldnames=rows[0], lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def timed(stmt):
    result = sql(stmt)
    data = sql("""SELECT TIMER_WAIT/1000000000,ROWS_EXAMINED,ROWS_SENT,ROWS_AFFECTED,SORT_ROWS,SQL_TEXT
        FROM performance_schema.events_statements_history
        WHERE THREAD_ID=PS_CURRENT_THREAD_ID() AND SQL_TEXT LIKE '%%/*bench*/%%'
        AND SQL_TEXT NOT LIKE 'SELECT TIMER_WAIT%' ORDER BY EVENT_ID DESC LIMIT 1""")
    ms, exam, sent, affected, sort, observed = data[0].split("\t")
    assert observed.rstrip(";") == stmt, (observed, stmt)
    return result, {
        "ms": float(ms),
        "examined": int(exam),
        "sent": int(sent),
        "affected": int(affected),
        "sorted": int(sort),
    }


def expected(a, filtered=True):
    lo, hi = ((a - 1) * 50000, a * 50000) if a < 4 else (150000, 151000)
    out = []
    for n in range(hi - 1, lo - 1, -1):
        k = n - lo
        hit = {1: k % 100 == 0, 2: k >= 49500, 3: k < 500, 4: k % 20 == 0}[a]
        if hit or not filtered:
            out.append(f"{n}\t{777 if hit else 1}")
        if len(out) == 20:
            return out


def query(a, kind, filtered=True):
    hint = "" if not kind else " FORCE INDEX (" + kind + ")"
    if kind == "ignore_eq":
        hint = " IGNORE INDEX (idx_eq)"
    return (
        "SELECT /*bench*/ ledger_id,delta FROM ledger"
        + hint
        + f" WHERE account_id={a}"
        + (" AND delta=777" if filtered else "")
        + " AND created_at>='2026-01-01'"
        + ORDER
    )


def prepare():
    sql("CREATE DATABASE skewlab; USE skewlab")
    sql(
        "UPDATE performance_schema.setup_consumers SET enabled='YES' WHERE name IN ('events_statements_current','events_statements_history')"
    )
    sql(
        "CREATE TABLE digit(d INT PRIMARY KEY); INSERT INTO digit VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)"
    )
    sql(
        f"CREATE TABLE ledger({COLUMNS}, KEY base({INDEX['base']})) STATS_AUTO_RECALC=0"
    )
    sql("""INSERT INTO ledger
        SELECT n, IF(n<150000,1+n DIV 50000,4+(n-150000) DIV 1000),
        IF(CASE WHEN n<50000 THEN MOD(n,100)=0 WHEN n<100000 THEN n>=99500
           WHEN n<150000 THEN n<100500 ELSE MOD(n,20)=0 END,777,1),
        TIMESTAMPADD(SECOND,n DIV 2,'2026-01-01'),REPEAT('x',48)
        FROM (SELECT a.d+10*b.d+100*c.d+1000*d.d+10000*e.d+100000*f.d n
        FROM digit a,digit b,digit c,digit d,digit e,digit f WHERE f.d<2) nums ORDER BY n""")
    assert sql(
        "SELECT COUNT(*),SUM(delta=777),COUNT(DISTINCT account_id) FROM ledger"
    ) == ["200000\t4000\t53"]
    sql("ANALYZE TABLE ledger")


def explain(stage, a, hint, filtered):
    stmt = query(a, hint, filtered)
    plan = json.loads("\n".join(sql("EXPLAIN FORMAT=JSON " + stmt)))
    actual = "\n".join(sql("EXPLAIN ANALYZE " + stmt))
    node = plan["query_block"]
    node = node.get("ordering_operation", node)["table"]
    plans.append(
        {
            "stage": stage,
            "case": CASES[a],
            "hint": hint or "auto",
            "filtered": int(filtered),
            "query": stmt,
            "key": node.get("key", "SCAN"),
            "est_scan": node["rows_examined_per_scan"],
            "pct": node["filtered"],
            "est_rows": node["rows_produced_per_join"],
            "tree": actual,
            "plan": plan,
        }
    )
    return plans[-1]["key"]


def reads(stage, tasks, reps):
    print(stage, flush=True)
    keys = {t: explain(stage, *t) for t in tasks}
    for r in range(-1, reps + 1):
        rng.shuffle(tasks)
        for a, h, f in tasks:
            result, metrics = timed(query(a, h, f))
            assert result == expected(a, f) and metrics["sent"] == 20, (
                a,
                h,
                f,
                result[:2],
                metrics,
            )
            if r > 0:
                samples.append(
                    dict(
                        stage=stage,
                        case=CASES[a],
                        hint=h or "auto",
                        filtered=int(f),
                        key=keys[a, h, f],
                        rep=r,
                        **metrics,
                    )
                )
    save("reads.csv", samples)
    (OUT / "plans.json").write_text(json.dumps(plans, indent=1) + "\n")


def run():
    prepare()
    tasks = [(a, "", True) for a in CASES]
    reads("analyzed", tasks, 10)
    sql("ANALYZE TABLE ledger UPDATE HISTOGRAM ON delta WITH 16 BUCKETS")
    hist = "SELECT histogram FROM information_schema.column_statistics WHERE schema_name='skewlab' AND table_name='ledger' AND column_name='delta'"
    meta["histogram"] = json.loads(sql(hist)[0])
    reads("histogram", tasks, 10)
    sql("UPDATE ledger SET delta=777 WHERE account_id>=5 AND MOD(ledger_id,10)<8")
    meta["shifted"] = sql("SELECT SUM(delta=777) FROM ledger")[0]
    reads("stale", tasks, 3)
    sql("ANALYZE TABLE ledger")
    meta["after_analyze"] = json.loads(sql(hist)[0])
    reads("reanalyzed", tasks, 3)
    sql("ANALYZE TABLE ledger UPDATE HISTOGRAM ON delta WITH 16 BUCKETS")
    meta["refreshed"] = json.loads(sql(hist)[0])
    reads("refreshed", tasks, 3)
    sql("UPDATE ledger SET delta=IF(MOD(ledger_id,20)=0,777,1) WHERE account_id>=5")
    sql("ANALYZE TABLE ledger DROP HISTOGRAM ON delta")
    sql("ALTER TABLE ledger ADD INDEX by_amount(delta)")
    sql("ANALYZE TABLE ledger")
    reads(
        "choice", [(a, h, True) for a in CASES for h in ["", "base", "by_amount"]], 12
    )
    sql(
        "ALTER TABLE ledger DROP INDEX by_amount, ADD INDEX idx_tail("
        + INDEX["idx_tail"]
        + "), ADD INDEX idx_eq("
        + INDEX["idx_eq"]
        + ")"
    )
    sql("ANALYZE TABLE ledger")
    reads(
        "composite",
        [
            (a, h, f)
            for a in CASES
            for h in ["", "base", "idx_tail", "idx_eq"]
            for f in [True, False]
        ],
        15,
    )
    (OUT / "env.json").write_text(json.dumps(meta, indent=1) + "\n")
    sql("ALTER TABLE ledger DROP INDEX base, DROP INDEX idx_tail")
    sql("ANALYZE TABLE ledger")
    reads("eq_only", [(a, "", f) for a in CASES for f in [True, False]], 10)
    writes()


def writes():
    rows = []

    def counts(table):
        return sql(
            f"SELECT COUNT(*),SUM(ledger_id),SUM(delta),SUM(account_id),SUM(CRC32(CONCAT_WS(',',ledger_id,account_id,delta,created_at,pad))) FROM {table}"
        )[0]

    init = counts("ledger")
    for kind in KINDS:
        cols = ["base", "idx_eq"] if kind == "both" else [kind]
        keys = ",".join(f"KEY {key}({INDEX[key]})" for key in cols)
        sql(f"CREATE TABLE w_{kind}({COLUMNS},{keys}) STATS_AUTO_RECALC=0")
        sql(f"INSERT INTO w_{kind} SELECT * FROM ledger ORDER BY ledger_id")
        assert counts("w_" + kind) == init
    sql("CREATE TEMPORARY TABLE batch LIKE ledger")
    for r in range(-3, 41):
        offset = (r + 3) * 500
        sql("DELETE FROM batch")
        sql(f"""INSERT INTO batch SELECT ledger_id+200000,1+MOD(ledger_id,3),
            IF(MOD(ledger_id,100)=0,777,1),TIMESTAMPADD(SECOND,100000,created_at),pad
            FROM ledger WHERE ledger_id BETWEEN {offset} AND {offset + 499}""")
        order = KINDS[:]
        rng.shuffle(order)
        for position, kind in enumerate(order):
            _, m = timed(
                f"INSERT /*bench*/ INTO w_{kind} SELECT * FROM batch ORDER BY ledger_id"
            )
            assert m["affected"] == 500
            if r > 0:
                rows.append(dict(rep=r, kind=kind, position=position + 1, **m))
    fingerprints = {kind: counts("w_" + kind) for kind in KINDS}
    assert len(set(fingerprints.values())) == 1
    meta["fingerprints"] = fingerprints
    for k in KINDS:
        sql("ANALYZE TABLE w_" + k)
    meta["index_pages"] = (
        sql("""SELECT table_name,index_name,stat_value,@@innodb_page_size
        FROM mysql.innodb_index_stats WHERE database_name='skewlab' AND table_name LIKE 'w_%'
        AND stat_name='size' ORDER BY table_name,index_name""")
    )
    save("writes.csv", rows)
    (OUT / "env.json").write_text(json.dumps(meta, indent=1) + "\n")
    print("PASS", len(samples), len(plans), len(rows), flush=True)


def main(job=run):
    if not __debug__:
        raise RuntimeError("Assertions required")
    global cli, meta, plans, samples
    OUT.mkdir(parents=True)
    print(OUT, flush=True)
    name = "plan-" + uuid.uuid4().hex[:12]
    cid = docker(
        "run",
        "-d",
        "--network",
        "none",
        "--name",
        name,
        "--memory",
        "2g",
        "--cpus",
        "2",
        "-e",
        "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
        IMAGE,
        "--skip-networking",
        "--innodb-buffer-pool-size=512M",
        "--innodb-stats-persistent-sample-pages=256",
    )
    try:
        for _ in range(120):
            if (
                docker("exec", cid, "cat", "/proc/1/comm") == "mysqld"
                and sp.run(
                    ["docker", "exec", cid, "mysqladmin", "-uroot", "ping"],
                    capture_output=True,
                    check=False,
                ).returncode
                == 0
            ):
                break
            time.sleep(1)
        else:
            raise RuntimeError("startup timeout")
        cli = sp.Popen(
            [
                "docker",
                "exec",
                "-i",
                cid,
                "mysql",
                "-uroot",
                "-NB",
                "--raw",
                "--unbuffered",
                "--skip-reconnect",
            ],
            stdin=sp.PIPE,
            stdout=sp.PIPE,
            text=True,
            encoding="utf8",
        )
        plans, samples = [], []
        meta = {
            "image": IMAGE,
            "server": sql(
                "SELECT VERSION(),@@innodb_buffer_pool_size,@@innodb_flush_log_at_trx_commit,@@sync_binlog,@@log_bin,@@transaction_isolation"
            )[0],
        }
        job()
    finally:
        if "cli" in globals():
            cli.stdin.close()
            cli.wait()
        docker("rm", "-fv", cid)


if __name__ == "__main__":
    main()
