from pathlib import Path
import csv
import statistics

if not __debug__:
    raise RuntimeError("Assertions required")

root = Path(__file__).resolve().parents[1] / "results"


def read(name):
    with (root / name).open(encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


fixed = read("fixed.csv")
assert sorted(r["condition"] for r in fixed) == ["0-0", "100-0", "1000-0", "1000-180"]
for row in fixed:
    data = read(f"commit-{row['condition']}.csv")
    assert len(data) == int(row["write_count"]) == 600
    assert [int(x["rank"]) for x in data] == list(range(1, 601))
    for key, out, scale in (
        ("client_ns", "client_ms", 1e6),
        ("server_ps", "server_ms", 1e9),
    ):
        series = [int(x[key]) for x in data]
        assert series == sorted(series) and min(series) > 0
        assert round(series[569] / scale, 4) == float(row[out])
    print(row["condition"], row["client_ms"], row["server_ms"])
ddl = read("ddl-limit.csv")
assert len(ddl) == 30
for i in range(1, 4):
    assert [int(row["measurement"]) for row in ddl if row["round"] == str(i)] == list(
        range(1, 11)
    )
assert [
    statistics.median(float(row[key]) for row in ddl)
    for key in ("before_ms", "after_ms")
] == [106, 1.315]
print("PASS: 4 x 600 foreground commits, 30 + 30 query plans")
with (root / "swap-primary.tsv").open(encoding="utf-8-sig") as f:
    swap = {row[0]: row[1:] for row in csv.reader(f, delimiter="\t")}
assert (root / "swap-primary.tsv").read_bytes() == (
    root / "swap-replica.tsv"
).read_bytes()
assert swap["result"] == swap["candidate"] == ["203", "3830"]
assert swap["phase"] == ["REJECTED", "0"] and swap["ledger"] == ["0", "0"]
print("PASS: equal sums, unpublished, no payouts on either node")
