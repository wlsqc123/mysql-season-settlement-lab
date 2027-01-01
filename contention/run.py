"""Run only inside a new isolated MySQL container. Requires Docker, Go and Python."""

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
    if sys.argv[1:] not in ([], ["--boundary"]):
        raise SystemExit("Usage: run.py [--boundary]")
    extra = sys.argv[1:]
    token = uuid.uuid4().hex[:12]
    out = ROOT / "evidence" / ("locks-" + token)
    out.mkdir(parents=True)
    print(out, flush=True)
    binary = out / "runner"
    sp.run(
        ["go", "build", "-mod=vendor", "-trimpath", "-o", str(binary), "./cmd/locks"],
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
        "locks-" + token,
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
        "--innodb-buffer-pool-size=512M",
        "--innodb-lock-wait-timeout=8",
        "--innodb-deadlock-detect=ON",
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
        ddl = (ROOT / "config/mysql/init/01-payout.sql").read_bytes()
        docker(
            "exec",
            "-i",
            cid,
            "mysql",
            "-uroot",
            input=b"CREATE DATABASE ops_lab; CREATE TABLE ops_lab.contention_sandbox(marker VARCHAR(20)); INSERT INTO ops_lab.contention_sandbox VALUES ('local-only-v1');\n"
            + ddl,
        )
        docker("cp", str(binary), cid + ":/tmp/runner")
        docker("exec", cid, "chmod", "+x", "/tmp/runner")
        with (out / ("boundary.jsonl" if extra else "events.jsonl")).open("wb") as log:
            sp.run(
                ["docker", "exec", cid, "/tmp/runner", *extra],
                stdout=log,
                check=True,
                timeout=900,
            )
    finally:
        docker("rm", "-fv", cid)
    sp.run([sys.executable, str(ROOT / "contention/check.py"), str(out)], check=True)


if __name__ == "__main__":
    run()
