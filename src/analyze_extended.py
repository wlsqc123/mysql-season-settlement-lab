import csv
import json
import math
import statistics as st
import sys
from datetime import datetime
from pathlib import Path

from verify_extended import verify


def stamp(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def check(d):
    b = int(d.name.split("-")[1])
    fault = d.name.split("-")[2] if d.name.startswith("Recovery") else ""
    observe = not d.name.startswith("Off")
    row = verify(d, b, fault, observe)

    def lines(name):
        return (d / name).read_text(encoding="utf-8-sig").splitlines()

    assert lines("mysql.tsv")[0].split() == [
        "8.4.13",
        "1",
        "1",
        "REPEATABLE-READ",
        "134217728",
    ]
    manifest = json.loads((d / "manifest.json").read_text())
    assert (
        manifest["RPS"],
        manifest["Workers"],
        manifest["Warm"],
        manifest["Base"],
        manifest["Tail"],
        manifest["Observe"],
    ) == (50, 12, 60, 60, 30, observe)
    ev = list(map(json.loads, lines("events.jsonl")))
    requests = list(csv.DictReader(lines("requests.csv")))
    rec = {
        "trial": d.name,
        "n": b,
        "persisted": row[1],
        "added": row[2],
        "recovery_s": row[3] / 1000,
        "published_s": row[4] / 1000,
        "all_requests": len(requests),
        "write_count": row[5],
        "write_p95": row[6],
    }
    ws = [r for r in requests if r["write"] == "1"]
    for label, period, a, z in [
        ("base_p95", "base", "due", "end"),
        ("acquire_p95", "run", "due", "acquired"),
        ("after_p95", "run", "acquired", "end"),
    ]:
        w = sorted(
            (int(r[z + "_ns"]) - int(r[a + "_ns"])) / 1e6
            for r in ws
            if r["phase"] == period
        )
        rec[label] = w[math.ceil(0.95 * len(w)) - 1]
    rec["diff_p95"] = rec["write_p95"] - rec["base_p95"]
    end = stamp(next(e["UTC"] for e in ev if e.get("Phase") == "published"))
    start = end - rec["published_s"]
    if fault:
        restart = stamp(next(e["restart"] for e in ev if "restart" in e))
        rec["restart_s"] = end - restart
        rec["skip_s"] = (
            stamp(max(e["UTC"] for e in ev if e.get("Phase") == "skip")) - restart
        )
        assert 0 < rec["skip_s"] < rec["restart_s"] <= rec["recovery_s"] + 0.01
    else:
        commits = [e for e in ev if e.get("Phase") == "commit"]
        assert len(commits) == 100000 // b
        rec["commit_s"] = sum(e["ElapsedUS"] for e in commits) / 1e6
    if observe:
        samples = list(map(json.loads, lines("samples.jsonl")))
        segment = [s for s in samples if start <= stamp(s["utc"]) <= end]
        rec["samples"] = len(segment)
        rec["window_s"] = stamp(segment[-1]["utc"]) - stamp(segment[0]["utc"])
        rec["sampled_redo_MiB_s"] = row[8] / 1048576 / rec["window_s"]
        rec["log_waits"] = row[9]
        rec["peak_age_MiB"] = row[10] / 1048576
        for key in [
            "Innodb_row_lock_waits",
            "Innodb_buffer_pool_wait_free",
            "Innodb_buffer_pool_pages_flushed",
        ]:
            rec[key] = int(segment[-1]["primary"][key]) - int(
                segment[0]["primary"][key]
            )
        rec["peak_dirty_pct"] = max(
            100
            * int(s["primary"]["Innodb_buffer_pool_pages_dirty"])
            / int(s["primary"]["Innodb_buffer_pool_pages_total"])
            for s in segment
        )
    return rec


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("No optimized interpreter")
    root = Path(sys.argv[1])
    rows = [
        check(d) for d in sorted(root.iterdir()) if (d / "replica-audit.tsv").is_file()
    ]
    if "--complete" in sys.argv:
        assert len(rows) == 26 and (root / "verified.csv").is_file()
        with (root / "analysis.csv").open("w", newline="") as f:
            w = csv.DictWriter(
                f, fieldnames=list(dict.fromkeys(k for r in rows for k in r))
            )
            w.writeheader()
            w.writerows(rows)
    print(len(rows), sum(r["all_requests"] for r in rows))
    for key in sorted({r["trial"].rsplit("-", 1)[0] for r in rows}):
        rs = [r for r in rows if r["trial"].rsplit("-", 1)[0] == key]
        if key in ("Off", "On"):
            continue
        print(
            key,
            len(rs),
            {
                k: round(st.median(r[k] for r in rs), 3)
                for k in rs[0]
                if k not in ("trial", "all_requests", "n")
            },
        )
