import csv
import hashlib
import json
import math
import sys
from datetime import datetime
from pathlib import Path
from statistics import median

from verify_latency import trial

if not __debug__:
    raise RuntimeError("Assertions required")
root = Path(sys.argv[1])
records = []


def pct(values):
    return sorted(values)[math.ceil(len(values) * 0.95) - 1]


def dur(x, y):
    return (int(x["end_ns"]) - int(x[y + "_ns"])) / 1e6


for f in sorted(root.glob("*/replica-audit.tsv")):
    d = f.parent
    info = trial(d)
    m = json.loads((d / "manifest.json").read_text())
    b = m["B"]
    ev = [json.loads(line) for line in (d / "events.jsonl").read_text().splitlines()]
    commits = [e for e in ev if e.get("Phase") == "commit"]
    assert [e["K"] for e in commits] == list(range(100000 // b))
    assert all(e["Attempt"] == 1 and e["Rows"] == b for e in commits)
    times = [
        datetime.fromisoformat(e["UTC"].replace("Z", "+00:00")).timestamp()
        for e in commits
    ]
    gaps = [(t2 - t1) * 1000 for t1, t2 in zip(times, times[1:])]
    assert median(gaps) > 175 if m["PauseMS"] else median(gaps) < 175
    req = list(csv.DictReader((d / "requests.csv").open()))
    for phase in ("base", "run"):
        reads = [r for r in req if r["phase"] == phase and r["write"] == "0"]
        writes = [r for r in req if r["phase"] == phase and r["write"] == "1"]
        info[phase + "_read"] = pct([dur(r, "due") for r in reads])
        v = json.loads((d / "verdict.json").read_text())
        assert len(req) == v["Load"]["requests"] and v["Load"]["errors"] == 0
        assert abs(info[phase + "_total"] - v["Load"][phase + "_1_p95_ms"]) < 0.0001
        assert abs(info[phase + "_read"] - v["Load"][phase + "_0_p95_ms"]) < 0.0001
    info["delta"] = info["run_total"] - info["base_total"]
    info["gap"] = median(gaps)
    info["plan"] = hashlib.sha256((d / "plan.csv").read_bytes()).hexdigest()
    info["input"] = hashlib.sha256((d / "input.csv").read_bytes()).hexdigest()
    records.append(info)
expected = {
    f"{group}-{i}"
    for group in ("Auto-100", "Auto-1000", "Paced-1000", "Split-100", "Split-1000")
    for i in range(1, 4)
}
assert {r["trial"] for r in records} == expected
assert len({(r["input"], r["plan"]) for r in records}) == 1
print(
    len(records),
    sum(r["requests"] for r in records),
    sum(r["run_writes"] for r in records),
)
for name in ("Auto-100", "Auto-1000", "Paced-1000", "Split-100", "Split-1000"):
    g = [r for r in records if r["trial"].rsplit("-", 1)[0] == name]
    if not g:
        continue
    print(name, len(g))
    for k in "publish_s gap base_total run_total delta run_db base_db run_read run_pool base_begin run_begin base_update run_update base_commit run_commit".split():
        vals = [r[k] for r in g if r[k] != ""]
        if vals:
            print(k, round(median(vals), 3), [round(v, 2) for v in vals])
