import json
import os
import subprocess as sp
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
IMAGE = "mysql@sha256:a81d043930e51745522bd5c430961cf8286f0a23f0a9a2a6e0108f7ea71b0902"


def docker(*args, **kw):
    return sp.check_output(["docker", *args], **kw).decode().strip()


def run():
    pilot = sys.argv[1:] == ["--pilot"]
    if not pilot and sys.argv[1:]:
        raise SystemExit("run.py [--pilot]")
    out = ROOT / "evidence" / ("commit-" + uuid.uuid4().hex[:12])
    out.mkdir(parents=True)
    print(out, flush=True)
    binary = out / "runner"
    sp.run(
        [
            "go",
            "build",
            "-mod=vendor",
            "-trimpath",
            "-o",
            str(binary),
            "./cmd/commitlab",
        ],
        cwd=ROOT / "go",
        env=dict(os.environ, GOOS="linux", GOARCH="amd64", CGO_ENABLED="0"),
        check=True,
    )
    cid = docker(
        "run",
        "-d",
        "--network",
        "none",
        "--name",
        out.name,
        "--platform",
        "linux/amd64",
        "--memory",
        "2g",
        "--cpus",
        "2",
        "-e",
        "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
        IMAGE,
        "--skip-networking",
        "--innodb-buffer-pool-size=128M",
        "--server-id=37",
        "--gtid-mode=ON",
        "--enforce-gtid-consistency=ON",
        "--performance-schema-events-statements-history-long-size=30000",
        "--performance-schema-events-waits-history-long-size=200000",
        "--binlog-expire-logs-seconds=3600",
    )
    try:
        info = json.loads(docker("inspect", cid))[0]
        if info["HostConfig"]["NetworkMode"] != "none" or info["HostConfig"]["Binds"]:
            raise RuntimeError("isolation")
        for _ in range(120):
            if (
                docker("exec", cid, "cat", "/proc/1/comm") == "mysqld"
                and sp.run(
                    ["docker", "exec", cid, "mysqladmin", "-uroot", "ping"],
                    capture_output=True,
                    check=False,
                ).returncode
                == 0
            ):
                break
            time.sleep(1)
        else:
            raise RuntimeError("startup")
        sql = (
            b"CREATE DATABASE ops_lab; USE ops_lab; CREATE TABLE commit_sandbox(marker INT); INSERT INTO commit_sandbox VALUES (3701);\n"
            + (ROOT / "sql/schema.sql").read_bytes()
        )
        docker("exec", "-i", cid, "mysql", "-uroot", input=sql)
        docker("cp", str(binary), cid + ":/tmp/runner")
        docker("exec", cid, "chmod", "+x", "/tmp/runner")
        with (out / "trace.jsonl").open("wb") as f:
            sp.run(
                ["docker", "exec", cid, "/tmp/runner", *sys.argv[1:]],
                stdout=f,
                check=True,
                timeout=1800,
            )
    finally:
        docker("rm", "-fv", cid)

    if not pilot:
        sp.run([sys.executable, str(ROOT / "commitlab/check.py"), str(out)], check=True)


if __name__ == "__main__":
    run()
