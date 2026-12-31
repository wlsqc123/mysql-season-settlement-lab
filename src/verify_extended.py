import csv
import json
import math
import sys
from datetime import datetime
from pathlib import Path


def verify(d, b, f, observe):
    def read(name):
        return (d / name).read_text(encoding="utf-8-sig")

    v = json.loads(read("verdict.json"))
    assert (
        v["Status"] == "PASS"
        and v["Engine"] == "mysql"
        and v["Replica"]
        and v["GTID"]
        and v["Published"]
    )
    assert (v["N"], v["B"], v["Fault"], v["Rows"], v["Paid"]) == (
        100000,
        b,
        f,
        100000,
        0,
    )
    assert read("primary-audit.tsv") == read("replica-audit.tsv")
    a = dict(
        (x[0], x[1:])
        for x in csv.reader(read("primary-audit.tsv").splitlines(), delimiter="\t")
    )
    assert (
        a["result"] == a["candidate"]
        and a["result"][0] == "100000"
        and a["wrong_balance"] == ["0"]
    )
    assert a["phase"] == ["PUBLISHED", "1"] and a["chunks"] == [
        str(100000 // b),
        "100000",
    ]
    evt = [json.loads(x) for x in read("events.jsonl").splitlines()]
    if f:
        expected = 50000 - (b if f == "F2" else 0)
        assert v["Attempts"] == 2 and v["Injected"] and v["RecoveryMS"] > 0
        assert (
            v["AtCrash"] == v["Skipped"] == expected
            and v["AddedAfter"] == 100000 - expected
            and v["DoneAtCrash"] == expected // b
        )
        assert [e["K"] for e in evt if e.get("Phase") == f] == [50000 // b - 1]
        assert [e["active_run"] for e in evt if "after_kill" in e] == [0]
    req = list(csv.DictReader(read("requests.csv").splitlines()))
    assert req and all(r["status"] == "OK" for r in req)
    assert int(a["activity"][1]) == sum(r["write"] == "1" for r in req)
    w = sorted(
        (int(r["end_ns"]) - int(r["due_ns"])) / 1e6
        for r in req
        if r["phase"] == "run" and r["write"] == "1"
    )
    assert w
    result = [
        d.name,
        v["AtCrash"],
        v["AddedAfter"],
        v["RecoveryMS"],
        v["PublishMS"],
        len(w),
        w[math.ceil(0.95 * len(w)) - 1],
    ]
    if observe:
        samples = [json.loads(x) for x in read("samples.jsonl").splitlines()]

        def ts(s):
            return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()

        end = ts(next(e["UTC"] for e in evt if e.get("Phase") == "published"))
        start = end - v["PublishMS"] / 1000
        segment = [s["primary"] for s in samples if start <= ts(s["utc"]) <= end]
        assert len(segment) >= 2

        def delta(key):
            values = [int(s[key]) for s in segment]
            assert values == sorted(values)
            return values[-1] - values[0]

        result += [
            len(segment),
            delta("Innodb_os_log_written"),
            delta("Innodb_log_waits"),
            max(
                int(s["Innodb_redo_log_current_lsn"])
                - int(s["Innodb_redo_log_checkpoint_lsn"])
                for s in segment
            ),
        ]
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run without optimization")
    root = Path(sys.argv[1])
    rows = []
    for b in (100, 1000):
        for f in ("F2", "F3"):
            for i in range(1, 4):
                rows.append(verify(root / f"Recovery-{b}-{f}-{i}", b, f, True))
        for m in ("On", "Off"):
            rows.append(verify(root / f"{m}-{b}", b, "", m == "On"))
        for i in range(1, 6):
            rows.append(verify(root / f"Measured-{b}-{i}", b, "", True))
    with (root / "verified.csv").open("w", newline="") as fp:
        writer = csv.writer(fp)
        writer.writerow(
            "trial,persisted,added,recovery_ms,publish_ms,writes,p95_ms,samples,sampled_redo_bytes,sampled_waits,peak_sampled_checkpoint_age".split(
                ","
            )
        )
        writer.writerows(rows)
    print("Verified", len(rows), "MySQL trials")
