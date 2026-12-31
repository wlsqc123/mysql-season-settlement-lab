import csv
import math
import statistics as st
import sys
from pathlib import Path

from verify_extended import verify

if not __debug__:
    raise RuntimeError("Assertions required")
root = Path(sys.argv[1])


def p95(v):
    return sorted(v)[math.ceil(0.95 * len(v)) - 1] / 1e6


runs = []
for i in range(1, 6):
    for b in (100, 1000):
        d = root / f"Measured-{b}-{i}"
        verify(d, b, "", True)
        with (d / "requests.csv").open() as f:
            rows = {int(r["id"]): r for r in csv.DictReader(f)}
            assert all(int(r["due_ns"]) == k * 20000000 for k, r in rows.items())
            runs.append(rows)
common = sorted(
    set.intersection(*[{k for k, r in x.items() if r["phase"] == "run"} for x in runs])
)
assert all(
    len({(x[k]["gid"], x[k]["write"], x[k]["due_ns"]) for x in runs}) == 1
    for k in common
)


def stage(r):
    t = [int(r[f + "_ns"]) for f in ["due", "sent", "start", "acquired", "end"]]
    return [b - a for a, b in zip(t, t[1:])]


for kind in (1, 0):
    ids = [k for k in common if int(runs[0][k]["write"]) == kind]
    print(kind, len(ids), common[0], common[-1])
    result = []
    for a, z in zip(runs[::2], runs[1::2]):
        x, y = ([stage(r[k]) for k in ids] for r in (a, z))
        m = {}
        for name, vals in [("a", x), ("z", y)]:
            for field, func in [
                ("total", sum),
                ("pre", lambda v: sum(v[:3])),
                ("post", lambda v: v[-1]),
                ("pool", lambda v: v[2]),
            ]:
                m[name + field] = p95(list(map(func, vals)))
        m["swapPost"] = p95([sum(v[:3]) + w[3] for v, w in zip(x, y)])
        m["swapPre"] = p95([sum(w[:3]) + v[3] for v, w in zip(x, y)])
        result.append(m)
    if kind == 1:
        with (root / "matched-writes.csv").open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    "repeat",
                    "first_common_id",
                    "last_common_id",
                    "writes",
                    "p95_100_ms",
                    "p95_1000_ms",
                ]
            )
            for i, r in enumerate(result, 1):
                writer.writerow(
                    [i, common[0], common[-1], len(ids), r["atotal"], r["ztotal"]]
                )
    for k in result[0]:
        vals = [r[k] for r in result]
        print(k, round(st.median(vals), 3), [round(v, 2) for v in vals])
