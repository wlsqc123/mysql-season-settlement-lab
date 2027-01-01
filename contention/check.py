"""Rebuild expected request sets and round statistics with the standard library."""

import csv
import hashlib
import io
import json
import math
import sys
from pathlib import Path
from statistics import median


def audit(data, label, expected):
    d = data[label]
    assert len(expected) == d["n"]
    totals = [0] * 4
    digest = hashlib.sha256()
    for key, (account, amount) in sorted(expected.items()):
        digest.update(f"{key}:{account}:{amount}\n".encode())
        totals[account - 1] += amount
    assert totals == d["balances"] and digest.hexdigest() == d["sha256"], label


def boundary(folder):
    records = [
        json.loads(line)
        for line in (folder / "boundary.jsonl").read_text().splitlines()
    ]
    assert len(records) == 7 and records[0]["type"] == "env"
    expected = {}
    for i in range(1, 4):
        row, proof = records[i * 2 - 1 : i * 2 + 1]
        assert row["type"] == "boundary" and row["round"] == i
        assert row["raw_error"] == row["handler_error"] == 1205
        assert row["own_rows"] == row["active_after_raw"] == "1"
        assert row["external_rows"] == row["active_after_handler"] == "0"
        assert row["replays"] == ["REPLAYED", "REPLAYED"]
        label = f"boundary-{i}-"
        for a in (1, 2):
            expected[label + str(a)] = (a, a + 10)
        audit({proof["case"]: proof}, label, expected)
    print("PASS: timeout boundary and replay checks x3")


def check(folder):
    if (folder / "boundary.jsonl").exists():
        boundary(folder)
        if folder.name != "results":
            return
    elif folder.name == "results":
        raise ValueError("missing timeout evidence")
    records = [
        json.loads(s) for s in (folder / "events.jsonl").read_text().splitlines()
    ]

    def find(kind):
        return [d for d in records if d["type"] == kind]

    (env,) = find("env")
    assert env["settings"] == "REPEATABLE-READ/8/1/1/536870912"
    assert len(find("audit")) == 38
    data = {d["case"]: d for d in find("audit")}
    audit(
        data,
        "scope",
        {f"seed-{i:03}": (1, 777 if i == 1 else 11) for i in range(1, 101)},
    )
    scan, indexed = find("scope")
    assert (
        scan["blocked"]
        and not indexed["blocked"]
        and scan["records"] > indexed["records"]
    )
    assert scan["plan"]["query_block"]["table"]["access_type"] == "ALL"
    assert indexed["plan"]["query_block"]["table"]["key"] == "ix_delta"
    edges = {d["case"]: d for d in find("edge")}
    assert (
        len(edges) == 12
        and edges["scan"]["data"] == "50"
        and edges["single"]["data"] == "1"
    )
    assert all(
        d["status"] == "WAITING/GRANTED" and d["waiter"] != d["blocker"]
        for d in edges.values()
    )
    (timeout,) = find("timeout")
    (replay,) = find("replay")
    assert timeout["code"] == 1205 and timeout["retry"] == "APPLIED"
    assert replay["conflict"] == 1644 and replay["results"] == {
        "APPLIED": 1,
        "REPLAYED": 3,
    }
    expected = {
        "held": (1, 11),
        "free": (2, 12),
        "timeout": (1, 11),
        "same-key": (1, 11),
    }
    cycles = find("cycle")
    assert {(d["case"], d["round"]) for d in cycles} == {
        (kind, i) for kind in ("fk", "pair") for i in range(1, 6)
    } and len(cycles) == 10
    for d in cycles:
        prefix = f"{d['case']}-{d['round']}-"
        e = edges[prefix]
        assert (
            e["waiter"] == d["a"]
            and e["blocker"] == d["b"]
            and e["table"] == "accounts"
        )
        assert e["held"].startswith("S" if d["case"] == "fk" else "X") and e[
            "requested"
        ].startswith("X")
        assert (
            d["victim"] in [0, 1]
            and d["code"] == 1213
            and d["victim_rows_before_retry"] == 0
        )
        for w in (0, 1):
            if d["case"] == "fk":
                expected[prefix + str(w)] = (1, 11)
            else:
                expected[f"{prefix}{w}a"] = (1 + w, 11 + w)
                expected[f"{prefix}{w}b"] = (2 - w, 12 - w)
    audit(data, "diagnostic", expected)
    assert len(find("deadlock")) == 2
    for d in find("deadlock"):
        assert (
            "WE ROLL BACK" in d["report"]
            and "accounts" in d["detail"]
            and "WAITING FOR THIS LOCK" in d["detail"]
        )
    kinds = ("hot", "split", "opposite", "ordered")
    rows = []
    for d in find("bench"):
        k, r = d["case"], d["round"]
        samples = d["samples"]
        size = 40 if r else 5
        assert len(samples) == 4 * size and {
            (s["Worker"], s["Seq"]) for s in samples
        } == {(w, j) for w in range(4) for j in range(size)}
        expected = {}
        for w in range(4):
            for j in range(size):
                key = f"w{w}-{j:03}-"
                if k in ("hot", "split"):
                    a = 1 if k == "hot" else w + 1
                    expected[key] = (a, a + 10)
                else:
                    for a in [1, 2]:
                        expected[key + str(a)] = (a, a + 10)
        audit(data, f"{k}-{r}", expected)
        assert sum(s["Retries"] for s in samples) == d["deadlocks"]
        t = sorted(s["Us"] for s in samples)
        assert min(t) > 0 and d["elapsed_us"] > 0
        if r:
            rows.append(
                {
                    "mode": k,
                    "round": r,
                    "transactions": len(t),
                    "credits": len(expected),
                    "deadlocks": d["deadlocks"],
                    "retried": sum(s["Retries"] > 0 for s in samples),
                    "max_retries": max(s["Retries"] for s in samples),
                    "waits": d["waits"],
                    "tps": round(len(t) * 1e6 / d["elapsed_us"], 3),
                    "p50_ms": median(t) / 1000,
                    "p95_ms": t[math.ceil(0.95 * len(t)) - 1] / 1000,
                    "max_ms": max(t) / 1000,
                }
            )
    assert len(find("bench")) == 36 and {
        (d["case"], d["round"]) for d in find("bench")
    } == {(k, r) for k in kinds for r in range(9)}
    b = io.StringIO()
    writer = csv.DictWriter(b, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    if folder.name == "results":
        assert (folder / "rounds.csv").read_text() == b.getvalue()
    else:
        (folder / "rounds.csv").write_text(b.getvalue(), encoding="utf8")
    for k in kinds:
        part = [row for row in rows if row["mode"] == k]
        print(
            k,
            {
                f: sum(x[f] for x in part)
                for f in ["transactions", "credits", "deadlocks", "retried", "waits"]
            },
            {f: median(x[f] for x in part) for f in ["tps", "p50_ms", "p95_ms"]},
            max(x["max_retries"] for x in part),
        )
    print(
        "PASS: 38 payout audits, lock edges, cycles, timeout, duplicate keys and 32 measured rounds"
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    check(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "results")
