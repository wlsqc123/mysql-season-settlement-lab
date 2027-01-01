"""Recompute summary from raw statement samples, without a DB."""

import csv
import io
import json
import math
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median


def verify(path):
    def rows(file):
        with (path / file).open(encoding="utf8") as f:
            return list(csv.DictReader(f))

    def key(r):
        return r["stage"], r["case"], r["hint"], int(r["filtered"])

    plans = json.loads((path / "plans.json").read_text(encoding="utf8"))
    env = json.loads((path / "env.json").read_text(encoding="utf8"))
    groups = defaultdict(list)
    config = {
        "analyzed": 10,
        "histogram": 10,
        "stale": 3,
        "reanalyzed": 3,
        "refreshed": 3,
        "choice": 12,
        "composite": 15,
        "eq_only": 10,
    }
    expected = set()
    for stage in config:
        for case in ["uniform", "recent", "old", "small"]:
            for hint in {
                "choice": ["auto", "base", "by_amount"],
                "composite": ["auto", "base", "idx_tail", "idx_eq"],
            }.get(stage, ["auto"]):
                for flag in [0, 1] if stage in ("eq_only", "composite") else [1]:
                    expected.add((stage, case, hint, flag))
    probe = (path / "trace.json").exists()
    if probe:
        config = {
            phase: 10
            for phase in ["base_only", "both", "order_off", "restored", "rollback"]
        }
        expected = {
            (stage, case, "auto", flag)
            for stage in config
            for case in ["uniform", "recent", "old", "small"]
            for flag in (0, 1)
        }
        expected.update(
            ("both", case, "ignore_eq", 0)
            for case in ["uniform", "recent", "old", "small"]
        )
        traces = json.loads((path / "trace.json").read_text())
        assert set(traces) == {f"{s}-{a}" for s in config for a in [1, 3]}
        for trace in traces.values():
            assert "ledger_id" in str(trace) and "END_RECORD" not in str(trace)
    else:
        assert env["shifted"] == "40750"
        assert (
            env["histogram"]["buckets"]
            == env["after_analyze"]["buckets"]
            == [[1, 0.98], [777, 1]]
        )
        assert env["refreshed"]["buckets"] == [[1, 0.79625], [777, 1]]
    lookup = {key(p): p for p in plans}
    assert set(lookup) == expected and len(plans) == len(expected)
    for p in plans:
        assert "rows=20 loops=1" in p["tree"] and p["query"].endswith("LIMIT 20")
        assert ("delta=777" in p["query"]) == bool(p["filtered"])
        node = p["plan"]["query_block"]
        node = node.get("ordering_operation", node)["table"]
        assert p["key"] == node.get("key", "SCAN") and p["pct"] == node["filtered"]
    for r in rows("reads.csv"):
        assert r["sent"] == "20" and r["affected"] == "0" and int(r["examined"]) >= 20
        assert r["key"] == lookup[key(r)]["key"]
        groups[key(r)].append(r)
    assert set(groups) == expected

    def stats(rs, n):
        assert sorted(int(r["rep"]) for r in rs) == list(range(1, n + 1))
        ts = sorted(float(r["ms"]) for r in rs)
        assert ts[0] > 0 and math.isfinite(ts[-1])
        return {
            "n": n,
            "median_ms": f"{median(ts):.4f}",
            "p95_ms": f"{ts[math.ceil(n * 0.95) - 1]:.4f}",
            "min_ms": ts[0],
            "max_ms": ts[-1],
        }

    report = []
    for k, rs in sorted(groups.items()):
        stage, case, hint, flag = k
        p = lookup[k]
        report.append(
            dict(
                stage=stage,
                case=case,
                hint=hint,
                filtered=flag,
                key=p["key"],
                filter_pct=p["pct"],
                rows_examined=median(int(r["examined"]) for r in rs),
                **stats(rs, config[stage]),
            )
        )
    if not probe:
        writes = defaultdict(list)
        positions = defaultdict(list)
        for r in rows("writes.csv"):
            assert int(r["affected"]) == 500
            writes[r["kind"]].append(r)
            positions[r["rep"]].append(int(r["position"]))
        assert (
            set(writes)
            == set(env["fingerprints"])
            == {"base", "idx_tail", "idx_eq", "both"}
        )
        assert len(set(env["fingerprints"].values())) == 1 and all(
            v.startswith("222000\t") for v in env["fingerprints"].values()
        )
        assert all(sorted(v) == [1, 2, 3, 4] for v in positions.values())
        for kind, rs in sorted(writes.items()):
            report.append(dict(stage="insert", key=kind, **stats(rs, 40)))
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=report[0], lineterminator="\n")
    w.writeheader()
    w.writerows(report)
    return buf.getvalue()


def verify_published(folder):
    # Expected observations apply to the published run, not to other servers.
    probe = folder / "probe"
    t = json.loads((probe / "trace.json").read_text())
    for phase in ("both", "restored"):
        for account in (1, 3):
            steps = t[f"{phase}-{account}"]["steps"][1]["join_optimization"]["steps"]
            order = next(
                x["reconsidering_access_paths_for_index_ordering"][
                    "index_order_summary"
                ]
                for x in steps
                if "reconsidering_access_paths_for_index_ordering" in x
            )
            assert (
                order["plan_changed"]
                and order["index"] == "base"
                and order["access_type"] == "index"
            )
    for p in json.loads((probe / "plans.json").read_text()):
        if p["case"] != "uniform" or p["filtered"]:
            continue
        if p["hint"] == "ignore_eq" or p["stage"] in ("base_only", "rollback"):
            assert (
                "Index range scan" in p["tree"]
                and "rows=20 loops=1" in p["tree"].splitlines()[-1]
            )
        elif p["stage"] == "order_off":
            assert "skip scan" in p["tree"] and "rows=50000 loops=1" in p["tree"]
        else:
            assert "Index scan" in p["tree"] and "rows=150020 loops=1" in p["tree"]
    with (probe / "reads.csv").open() as f:
        for r in csv.DictReader(f):
            if (
                r["case"] == "uniform"
                and r["filtered"] == "0"
                and r["stage"] != "order_off"
            ):
                full = r["stage"] in ("both", "restored") and r["hint"] == "auto"
                assert int(r["examined"]) == (150020 if full else 20)
    with (folder / "reads.csv").open() as f:
        for r in csv.DictReader(f):
            if r["stage"] == "analyzed":
                assert (
                    int(r["examined"])
                    == {"uniform": 2000, "recent": 20, "old": 49520, "small": 400}[
                        r["case"]
                    ]
                )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    folder = (
        Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "results"
    )
    content = verify(folder)
    if len(sys.argv) > 1:
        print(content, end="")
    else:
        assert content == (folder / "summary.csv").read_text(encoding="utf8")
        assert verify(folder / "probe") == (folder / "probe" / "summary.csv").read_text(
            encoding="utf8"
        )
        verify_published(folder)
        print("PASS: read matrix, plan keys, sample counts, write checks and summary")
