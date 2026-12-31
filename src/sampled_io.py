"""Summarize only snapshots inside the publication window. No DB access."""

import csv
import json
import sys
from datetime import datetime
from pathlib import Path
from statistics import median


def seconds(utc):
    return datetime.fromisoformat(utc.replace("Z", "+00:00")).timestamp()


def summarize(folder):
    def lines(name):
        return [json.loads(line) for line in (folder / name).read_bytes().splitlines()]

    verdict = json.loads((folder / "verdict.json").read_bytes())
    assert verdict["Status"] == "PASS" and verdict["Published"]
    (end,) = [
        seconds(e["UTC"])
        for e in lines("events.jsonl")
        if e.get("Phase") == "published"
    ]
    start = end - verdict["PublishMS"] / 1000
    samples = [s for s in lines("samples.jsonl") if start <= seconds(s["utc"]) <= end]
    span = seconds(samples[-1]["utc"]) - seconds(samples[0]["utc"])
    assert span > 0

    def values(key):
        return [int(s["primary"][key]) for s in samples]

    def delta(key):
        seq = values(key)
        assert seq == sorted(seq)
        return seq[-1] - seq[0]

    return dict(
        trial=folder.name,
        samples=len(samples),
        window_s=span,
        data_fsyncs=delta("Innodb_data_fsyncs"),
        data_fsyncs_per_s=delta("Innodb_data_fsyncs") / span,
        redo_MiB_per_s=delta("Innodb_os_log_written") / 1048576 / span,
        log_waits=delta("Innodb_log_waits"),
        row_lock_waits=delta("Innodb_row_lock_waits"),
        wait_free=delta("Innodb_buffer_pool_wait_free"),
        max_unflushed_bytes=max(
            x - y
            for x, y in zip(
                values("Innodb_redo_log_current_lsn"),
                values("Innodb_redo_log_flushed_to_disk_lsn"),
            )
        ),
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Assertions required")
    root = Path(sys.argv[1])
    groups = ["Auto-100", "Auto-1000", "Paced-1000", "Split-100", "Split-1000"]
    rows = [summarize(root / f"{g}-{i}") for g in groups for i in (1, 2, 3)]
    with (root / "io.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    for group in groups:
        series = [r for r in rows if r["trial"].rsplit("-", 1)[0] == group]
        print(
            group,
            {
                key: round(median(r[key] for r in series), 3)
                for key in rows[0]
                if key != "trial"
            },
        )
