import csv
import json
import math
import statistics
import sys
from pathlib import Path

from verify_extended import verify


def trial(d):
    mode, b, i = d.name.split("-")
    b = int(b)
    read = lambda name: (d / name).read_text(encoding="utf-8-sig")
    rec = verify(d, b, "", True)
    m = json.loads(read("manifest.json"))
    assert (
        m["N"],
        m["Path"],
        m["B"],
        m["Warm"],
        m["Base"],
        m["Tail"],
        m["Workers"],
        m["RPS"],
        m["PauseMS"],
    ) == (100000, "C", b, 10, 20, 5, 12, 50, 180 if mode == "Paced" else 0)
    assert read("mysql.tsv").splitlines()[0].split() == [
        "8.4.13",
        "1",
        "1",
        "REPEATABLE-READ",
        "134217728",
    ]
    req = list(csv.DictReader(read("requests.csv").splitlines()))
    assert all(
        int(r["id"]) == k and int(r["due_ns"]) == k * 20000000
        for k, r in enumerate(req)
    )
    result = dict(
        trial=d.name,
        requests=len(req),
        publish_s=rec[4] / 1000,
        run_writes=rec[5],
        log_waits=rec[9],
    )
    for phase in ["base", "run", "tail"]:
        writes = [r for r in req if r["phase"] == phase and r["write"] == "1"]
        assert writes
        keys = (
            ["due", "sent", "start", "acquired"]
            + (["begun", "updated"] if mode == "Split" else [])
            + ["end"]
        )
        for r in writes:
            ts = [int(r[k + "_ns"]) for k in keys]
            assert ts[1:] == sorted(ts[1:])
            if mode != "Split":
                assert r["begun_ns"] == r["updated_ns"] == "0"

        def pct(a, z):
            x = sorted((int(r[z + "_ns"]) - int(r[a + "_ns"])) / 1e6 for r in writes)
            return x[math.ceil(len(x) * 0.95) - 1]

        for label, a, z in [
            ("total", "due", "end"),
            ("schedule", "due", "sent"),
            ("queue", "sent", "start"),
            ("pool", "start", "acquired"),
            ("db", "acquired", "end"),
            ("begin", "acquired", "begun"),
            ("update", "begun", "updated"),
            ("commit", "updated", "end"),
        ]:
            result[phase + "_" + label] = pct(a, z) if a in keys and z in keys else ""
    assert abs(result["run_total"] - rec[6]) < 1e-6
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions must be enabled")
    root = Path(sys.argv[1])
    groups = ["Auto-100", "Auto-1000", "Paced-1000", "Split-100", "Split-1000"]
    rows = [trial(root / f"{group}-{i}") for group in groups for i in (1, 2, 3)]
    with (root / "latency-verified.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(
        "PASS: 15 trials, 1,500,000 rows verified, primary and replica agree,",
        sum(r["requests"] for r in rows),
        "requests",
    )
    for group in groups:
        g = [r for r in rows if r["trial"].rsplit("-", 1)[0] == group]
        print(
            group,
            {
                k: round(statistics.median(r[k] for r in g), 3)
                for k in [
                    "publish_s",
                    "base_total",
                    "run_total",
                    "run_pool",
                    "run_db",
                    "run_update",
                    "run_commit",
                ]
                if g[0][k] != ""
            },
        )
