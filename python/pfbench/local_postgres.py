"""A dedicated, loopback-only benchmark server. Never reuse a user's database."""

import json
import os
import secrets
import subprocess
import time

from .datasets import ROOT

CONNECTION = ROOT / "data/postgres/connection.json"
CONTAINER = "pfbench-postgres19"
# Pin the verified image digest so a moving Docker tag cannot change a benchmark.
IMAGE = "postgres:19@sha256:4ea94de574c17f0372722806c949757050fbb1cd7648410fe45d6bba275cc00e"


def dsn() -> str:
    if value := os.environ.get("PFBENCH_PG_DSN"):
        return value
    if CONNECTION.is_file():
        return json.loads(CONNECTION.read_text())["dsn"]
    raise RuntimeError(
        "Start the isolated server with pfbench postgres-start or set PFBENCH_PG_DSN"
    )


def start():
    """Create only our named container. A pre-existing name is never replaced."""
    import psycopg

    if CONNECTION.is_file():
        subprocess.run(["docker", "start", CONTAINER], check=True, capture_output=True)
    else:
        folder = CONNECTION.parent
        folder.mkdir(parents=True, exist_ok=True)
        password = secrets.token_urlsafe(24)
        env = os.environ | {"POSTGRES_PASSWORD": password}
        subprocess.run(
            [
                "docker",
                "run",
                "-d",
                "--name",
                CONTAINER,
                "--cpus",
                "4",
                "--memory",
                "2g",
                "--shm-size",
                "512m",
                "-p",
                "127.0.0.1:55432:5432",
                "-e",
                "POSTGRES_PASSWORD",
                "-e",
                "POSTGRES_DB=pfbench",
                "-v",
                f"{folder.resolve()}/pgdata:/var/lib/postgresql",
                IMAGE,
            ],
            env=env,
            check=True,
            capture_output=True,
        )
        fd = os.open(CONNECTION, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as target:
            json.dump(
                {
                    "dsn": f"postgresql://postgres:{password}@127.0.0.1:55432/pfbench",
                    "image": IMAGE,
                },
                target,
            )
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(dsn(), connect_timeout=2) as connection:
                version = connection.execute("SHOW server_version").fetchone()[0]
                print(f"PostgreSQL {version}, isolated container {CONTAINER}, localhost:55432")
                return
        except psycopg.OperationalError:
            time.sleep(0.5)
    raise TimeoutError("PostgreSQL readiness exceeded 60s; inspect docker logs pfbench-postgres19")


def stop():
    """Stop only this project's container; retain its data for reproducibility."""
    subprocess.run(["docker", "stop", CONTAINER], check=True, capture_output=True)
