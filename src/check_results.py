"""Check the published snapshot, without connecting to MySQL."""

import csv
from pathlib import Path
from statistics import median
from collections import Counter

if not __debug__:
    raise RuntimeError("Run without -O")
root = Path(__file__).resolve().parents[1] / "results"


def read(name):
    with (root / name).open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def group(rows, prefix, count):
    selected = [r for r in rows if r["trial"].rsplit("-", 1)[0] == prefix]
    assert len(selected) == count and {r["trial"] for r in selected} == {
        f"{prefix}-{i}" for i in range(1, count + 1)
    }
    return selected


def check(rows, keys, expected):
    actual = [f"{median(float(r[k]) for r in rows):.2f}" for k in keys.split()]
    print(rows[0].get("trial", "matched"), keys, *actual)
    assert actual == expected.split(), (actual, expected)


trials = read("trials.csv")
assert Counter(r["suite"] for r in trials) == {
    "original": 58,
    "extended": 26,
    "latency": 15,
}
assert len({r["trial"] for r in trials}) == 99
assert all(r["status"] == "PASS" and int(r["errors"]) == 0 for r in trials)
faults = read("faults.csv")
assert len(faults) == 18 and sum(int(r["paid"]) for r in faults) == 3045
for i in range(1, 7):
    for r in group(faults, f"F{i}", 3):
        assert r["published"] == str(i != 6) and int(r["paid"]) == (
            203 if i != 6 else 0
        )
        if i < 4:
            assert int(r["added"]) == (3 if i == 3 else 103)
ext = read("extended.csv")
lat = read("latency-verified.csv")
io = read("io.csv")
for suite, rows, key in [
    ("extended", ext, "all_requests"),
    ("latency", lat, "requests"),
]:
    source = {r["trial"]: r["requests"] for r in trials if r["suite"] == suite}
    assert len(rows) == len(source) and {r["trial"]: r[key] for r in rows} == source
assert len(io) == 15 and {r["trial"] for r in io} == {r["trial"] for r in lat}
assert sum(int(r["requests"]) for r in lat) == 37961
assert sum(int(r["n"]) for r in trials if r["suite"] == "latency") == 1500000
for b, normal, pre, post in [
    (100, "23.92 16.64 34.76 0.79", "12.71 1.20", "12.71"),
    (1000, "4.55 2.11 39.17 4.31", "1.99 0.16", "1.93"),
]:
    check(
        group(ext, f"Measured-{b}", 5),
        "published_s commit_s write_p95 sampled_redo_MiB_s",
        normal,
    )
    for fault in ("F2", "F3"):
        rows = group(ext, f"Recovery-{b}-{fault}", 3)
        for r in rows:
            assert (
                int(r["added"])
                == 50000 + (b if fault == "F2" else 0)
                == 100000 - int(r["persisted"])
            )
        if fault == "F2":
            check(rows, "recovery_s skip_s", pre)
        else:
            check(rows, "recovery_s", post)
matched = read("matched-writes.csv")
assert len(matched) == 5 and all(r["writes"] == "44" for r in matched)
check(matched, "p95_100_ms p95_1000_ms", "38.45 39.17")
for name, target, rate in [
    ("Auto-100", "23.34 24.43 34.88", "160.37"),
    ("Auto-1000", "4.41 23.98 43.88", "159.99"),
    ("Paced-1000", "22.25 23.86 27.16", "62.99"),
]:
    check(group(lat, name, 3), "publish_s base_total run_total", target)
    check(group(io, name, 3), "data_fsyncs_per_s", rate)
for b, target in [
    (100, "1.27 1.21 1.95 1.70 12.45 26.34"),
    (1000, "1.23 1.30 1.83 1.84 12.39 28.37"),
]:
    check(
        group(lat, f"Split-{b}", 3),
        "base_begin run_begin base_update run_update base_commit run_commit",
        target,
    )
print("PASS: 99 trial summaries and portfolio metrics")
