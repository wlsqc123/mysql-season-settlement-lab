"""Reconstruct per-request COMMIT and verify the fixed cohort."""

import csv
import gzip
import io
import json
import math
import re
import statistics as st
import sys
from pathlib import Path

PUB = Path(__file__).resolve().parent / "results"


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def p95(v):
    return sorted(v)[math.ceil(0.95 * len(v)) - 1]


def parse(x):
    b, i, r, s, h = [x[k] for k in ("Block", "Index", "Redo", "Bin", "Batch")]
    k = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))[b][i // 2]
    require(
        (r, s, h) == (1 + k // 2, 1 - k % 2, (b + i // 2 + i % 2) % 2),
        "condition order",
    )
    require(x["Version"] == "8.4.13" and x["Seconds"] == 20, "environment")
    require(
        len(x["BGLag"]) == 600 * h and x["Rows"] == 600000 * h, "background batches"
    )
    require(len(x["Writes"]) == 240 and x["Reads"] == 960, "request count")
    w = {a["ID"]: a for a in x["Writes"]}
    require(
        len(w) == 240
        and all(
            0 <= t < 1200 and 0 < w[t]["Gid"] < 200000 and w[t]["Gid"] % 2 == 1
            for t in w
        ),
        "write keys",
    )
    require(all(sum(t // 100 == j for t in w) == 20 for j in range(12)), "request mix")
    stmts = {}
    bg = []
    seen = {}
    for tid, e, a, z, q, last in x["Statements"]:
        a, z = int(a), int(z)
        require(z > a and (tid, e) not in seen, "statement key")
        seen[tid, e] = int(last)
        if q == "COMMIT /*bg*/":
            bg.append((a, z))
            continue
        m = re.fullmatch(r"COMMIT /\*fg:(\d+)\*/", q)
        require(m and int(m[1]) not in stmts, "duplicate or invalid COMMIT tag")
        stmts[int(m[1])] = (tid, e, a, z)
    require(stmts.keys() == w.keys() and len(bg) == 600 * h, "missing statement")
    direct = {}
    done = {}
    redo_sync = []
    binary = []
    wait_keys = set()
    for tid, a, z, name, op, wid, parent, kind in x["Waits"]:
        if name == "wait/synch/cond/sql/MYSQL_BIN_LOG::COND_done" and op == "wait":
            require(
                kind == "STATEMENT"
                and (tid, parent) in seen
                and int(parent) < int(wid) <= seen[tid, parent]
                and int(z) >= int(a)
                and (tid, wid) not in wait_keys,
                "unmatched COND_done",
            )
            wait_keys.add((tid, wid))
            done[tid, parent] = done.get((tid, parent), 0) + (int(z) - int(a)) / 1e9
        if op != "sync":
            continue
        require(int(z) >= int(a) and (tid, wid) not in wait_keys, "invalid sync")
        wait_keys.add((tid, wid))
        ms = (int(z) - int(a)) / 1e9
        if name == "wait/io/file/sql/binlog":
            require(
                kind == "STATEMENT"
                and (tid, parent) in seen
                and int(parent) < int(wid) <= seen[tid, parent],
                "unmatched binlog wait",
            )
            direct[tid, parent] = direct.get((tid, parent), 0) + ms
            binary.append(ms)
        if name == "wait/io/file/innodb/innodb_log_file":
            redo_sync.append(ms)
    require(redo_sync and (s == 1) == bool(binary), "instrumentation")
    details = []
    for t in sorted(w):
        if t < 200:
            continue
        v = w[t]
        tid, e, a, z = stmts[t]
        duration = (z - a) / 1e9
        require(
            v["Go"] > 0 and v["Update"] > 0,
            "timer mismatch",
        )
        own = direct.get((tid, e), 0)
        require(
            own + done.get((tid, e), 0) <= duration + 0.05, "wait exceeds statement"
        )
        details.append(
            {
                "block": b + 1,
                "position": i + 1,
                "redo": r,
                "binlog": s,
                "load": h,
                "id": t,
                "gid": v["Gid"],
                "go_ms": v["Go"] / 1000,
                "update_ms": v["Update"] / 1000,
                "dispatch_ms": v["Dispatch"] / 1000,
                "server_ms": duration,
                "own_bin_sync_ms": own,
                "cond_done_ms": done.get((tid, e), 0),
                "thread": tid,
                "event": e,
                "bg_commit_overlap": int(any(u < z and v1 > a for u, v1 in bg)),
            }
        )
    require(len(details) == 200, "cohort")
    cs = x["Counters"]
    require(len(cs) == 21, "monitor samples")

    def delta(k):
        a = [c["Innodb_" + k] for c in cs]
        require(a == sorted(a), "counter reset")
        return a[-1] - a[0]

    def col(k):
        return [p[k] for p in details]

    lag = x["BGLag"][100:] or [0]
    tail = sorted(details, key=lambda v: v["server_ms"])[-10:]

    def portion(key):
        return sum(j[key] for j in tail) / sum(j["server_ms"] for j in tail)

    row = {
        "block": b + 1,
        "position": i + 1,
        "redo": r,
        "binlog": s,
        "load": h,
        "server_p95": p95(col("server_ms")),
        "go_p95": p95(col("go_ms")),
        "update_p95": p95(col("update_ms")),
        "p99_ms": sorted(col("server_ms"))[197],
        "max_ms": max(col("server_ms")),
        "cond_n": sum(i > 0 for i in col("cond_done_ms")),
        "tail_cond_n": sum(i["cond_done_ms"] > 0 for i in tail),
        "tail_cond_share": portion("cond_done_ms"),
        "server_p50": st.median(col("server_ms")),
        "go_shorter_n": sum(v["go_ms"] < v["server_ms"] for v in details),
        "go_minus_server_min": min(v["go_ms"] - v["server_ms"] for v in details),
        "go_minus_server_p95": p95([p["go_ms"] - p["server_ms"] for p in details]),
        "own_bin_n": sum(v > 0 for v in col("own_bin_sync_ms")),
        "own_bin_p95": p95(col("own_bin_sync_ms")),
        "tail_bin_share": portion("own_bin_sync_ms"),
        "redo_sync_p95_full": p95(redo_sync),
        "bin_sync_p95_full": p95(binary or [0]),
        "bg_overlap_n": sum(col("bg_commit_overlap")),
        "dispatch_max": max(col("dispatch_ms")),
        "bg_lag_p95": p95(lag) / 1000,
        "bg_lag_max": max(lag) / 1000,
        "bg_end_ms": x["BGFinish"] / 1000,
        "redo_fsync": delta("os_log_fsyncs"),
        "redo_mib": delta("os_log_written") / 2**20,
        "log_waits": delta("log_waits"),
        "row_waits": delta("row_lock_waits"),
        "wait_free": delta("buffer_pool_wait_free"),
        "dirty_peak": max(c["Innodb_buffer_pool_pages_dirty"] for c in cs),
        "checkpoint_age_mib": max(
            c["Innodb_redo_log_current_lsn"] - c["Innodb_redo_log_checkpoint_lsn"]
            for c in cs
        )
        / 2**20,
        "bin_sync_full": len(binary),
        "redo_sync_full": len(redo_sync),
    }
    return row, details, sorted((t, v["Gid"]) for t, v in w.items())


def analyze(lines):
    rows = []
    samples = []
    plan = None
    for n, line in enumerate(lines):
        row, details, keys = parse(json.loads(line))
        require(
            (row["block"], row["position"]) == (n // 8 + 1, n % 8 + 1), "round order"
        )
        if plan is None:
            plan = keys
        require(plan == keys, "different write schedule")
        rows.append(row)
        samples.extend(details)
    require(len(rows) == 32, "incomplete run")
    return rows, samples


def csv_bytes(rows):
    f = io.StringIO()
    writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(
            {k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()}
        )
    return f.getvalue().encode()


def contrasts(rows):
    """Compare round percentiles within each block, never pooled request tails."""

    def find(b, r, s, h):
        return next(
            v["server_p95"]
            for v in rows
            if (v["block"], v["redo"], v["binlog"], v["load"]) == (b, r, s, h)
        )

    def diff(b, r, s):
        return find(b, r, s, 1) - find(b, r, s, 0)

    def record(label, values):
        drop = [st.median(values[:i] + values[i + 1 :]) for i in range(4)]
        return {
            "contrast_ms": label,
            **{f"b{i + 1}": v for i, v in enumerate(values)},
            "median": st.median(values),
            "positive": sum(v > 0 for v in values),
            "omit_one_min": min(drop),
            "omit_one_max": max(drop),
        }

    blocks = range(1, 5)
    for r, s in [(1, 1), (1, 0), (2, 1), (2, 0)]:
        yield record(f"load_{r}{s}", [diff(b, r, s) for b in blocks])
    for r, s in [(1, 0), (2, 1), (2, 0)]:
        yield record(
            f"loaded_11_minus_{r}{s}",
            [find(b, 1, 1, 1) - find(b, r, s, 1) for b in blocks],
        )
        yield record(
            f"load_delta_11_minus_{r}{s}",
            [diff(b, 1, 1) - diff(b, r, s) for b in blocks],
        )
    for h in (0, 1):
        yield record(
            f"interaction_load{h}",
            [
                find(b, 1, 1, h)
                - find(b, 1, 0, h)
                - find(b, 2, 1, h)
                + find(b, 2, 0, h)
                for b in blocks
            ],
        )


def main():
    export = len(sys.argv) == 2
    if export:
        path = Path(sys.argv[1])
        raw = (path / "trace.jsonl").read_bytes()
    else:
        raw = gzip.decompress((PUB / "trace.jsonl.gz").read_bytes())
    rows, samples = analyze(raw.splitlines())
    if export:
        (path / "trace.jsonl.gz").write_bytes(gzip.compress(raw, mtime=0))
    for name, data in [
        ("rounds.csv", rows),
        ("requests.csv", samples),
        ("contrasts.csv", list(contrasts(rows))),
    ]:
        if export:
            (path / name).write_bytes(csv_bytes(data))
        else:
            require(
                (PUB / name).read_bytes().replace(b"\r\n", b"\n") == csv_bytes(data),
                name,
            )
    print(
        "redo binlog load server_p95_ms go_p95_ms update_p95_ms redo_fsync tail_bin_share own_bin_p95_ms"
    )
    for r, s in ((1, 1), (1, 0), (2, 1), (2, 0)):
        group = [p for p in rows if p["redo"] == r and p["binlog"] == s]
        for h in [0, 1]:
            print(
                r,
                s,
                h,
                *[
                    round(st.median(p[k] for p in group if p["load"] == h), 3)
                    for k in (
                        "server_p95",
                        "go_p95",
                        "update_p95",
                        "redo_fsync",
                        "tail_bin_share",
                        "own_bin_p95",
                    )
                ],
            )
    print("PASS", len(rows), len(samples))


if __name__ == "__main__":
    main()
