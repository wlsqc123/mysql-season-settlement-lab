"""Recalculate foreground COMMIT p95 in equal, non-overlapping 60 s windows."""

import csv
import json
import math
import sys
from datetime import datetime
from pathlib import Path


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def trial(folder):
    def read(name):
        return (folder / name).read_text(encoding="utf-8-sig")

    cfg = json.loads(read("probe.json"))
    assert folder.name == f"{cfg['batch']}-{cfg['pause']}"
    assert read("settings.tsv").split() == [
        "8.4.13",
        "1",
        "1",
        "134217728",
        "REPEATABLE-READ",
    ]
    requests = list(csv.DictReader(read("requests.csv").splitlines()))
    assert all(
        r["status"] == "OK" and int(r["id"]) == i and int(r["due_ns"]) == i * 20000000
        for i, r in enumerate(requests)
    )
    assert len([r for r in requests if r["phase"] == "run"]) == 3000
    writes = [r for r in requests if r["write"] == "1"]
    warm, run, tail = (
        [r for r in writes if r["phase"] == phase] for phase in ("warm", "run", "tail")
    )
    assert (len(warm), len(run)) == (60, 600)
    # With no overlap across boundaries, server start order identifies the same population.
    for first, second in [(warm, run), (run, tail)]:
        assert max(int(r["end_ns"]) for r in first) < min(
            int(r["updated_ns"]) for r in second
        )
    server = [list(map(int, row.split())) for row in read("server.tsv").splitlines()]
    regular = sorted([x for x in server if x[0] != cfg["bg"]], key=lambda x: x[2])
    assert len(regular) == len(writes) and len(server) - len(regular) == cfg["chunks"]
    assert len({(x[0], x[1]) for x in server}) == len(server)
    assert all(x[3] - x[2] == x[4] and x[4] > 0 for x in server)
    samples = list(map(json.loads, read("samples.jsonl").splitlines()))
    start, end = [
        datetime.fromisoformat(cfg[k].replace("Z", "+00:00")) for k in ("start", "end")
    ]
    assert (end - start).total_seconds() == 60
    selected = [
        s
        for s in samples
        if start <= datetime.fromisoformat(s["utc"].replace("Z", "+00:00")) < end
    ]
    assert len(selected) >= 55

    def delta(k):
        return int(selected[-1]["primary"][k]) - int(selected[0]["primary"][k])

    def timing(a, b):
        return round(p95([int(r[b + "_ns"]) - int(r[a + "_ns"]) for r in run]) / 1e6, 4)

    # Keep the server and client order statistics independent.
    client_ns = sorted(int(r["end_ns"]) - int(r["updated_ns"]) for r in run)
    server_ps = sorted(x[4] for x in regular[60:660])
    with (folder / "commit-order.csv").open("w", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["rank", "client_ns", "server_ps"])
        for rank, (ns, ps) in enumerate(zip(client_ns, server_ps), 1):
            writer.writerow([rank, ns, ps])

    before, after = (json.loads(read(name + ".json")) for name in ("before", "after"))

    def misc(event):
        prev, cur = (
            list(map(int, part["wait/io/file/" + event].split(",")))
            for part in (before, after)
        )
        return round((cur[1] - prev[1]) / 1e12, 4)

    result = dict(
        condition=folder.name,
        write_count=len(run),
        client_ms=timing("updated", "end"),
        server_ms=round(p95([x[4] for x in regular[60:660]]) / 1e9, 4),
        total_ms=timing("due", "end"),
        schedule_ms=timing("due", "sent"),
        background_commits_including_warmup=cfg["chunks"],
        samples=len(selected),
        log_waits=delta("Innodb_log_waits"),
        row_lock_waits=delta("Innodb_row_lock_waits"),
        wait_free=delta("Innodb_buffer_pool_wait_free"),
        fsync_count=delta("Innodb_data_fsyncs"),
        peak_checkpoint_age_bytes=max(
            int(s["primary"]["Innodb_redo_log_current_lsn"])
            - int(s["primary"]["Innodb_redo_log_checkpoint_lsn"])
            for s in selected
        ),
        peak_dirty_pages=max(
            int(s["primary"]["Innodb_buffer_pool_pages_dirty"]) for s in selected
        ),
        sampled_gtid_differences=sum(
            s["primary"]["source_gtid"] != s["replica"]["applied"] for s in selected
        ),
        redo_misc_s_full=misc("innodb/innodb_log_file"),
        binlog_misc_s_full=misc("sql/binlog"),
    )
    return result, [
        (r["id"], r["gid"], r["write"]) for r in requests if r["phase"] == "run"
    ]


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    root = Path(sys.argv[1])
    rows, plans = zip(
        *(trial(root / name) for name in ("0-0", "100-0", "1000-0", "1000-180"))
    )
    assert all(plan == plans[0] for plan in plans)
    with (root / "fixed.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    for r in rows:
        print(r)
