"""Consistent offline logical snapshot of both nodes under the coordinator lock."""

from pathlib import Path
import os
import subprocess
from cluster import NODES, PORT, BIN, HOME, EXTERNAL, Cluster


def snapshot(directory, restore=False):
    if any(EXTERNAL):
        raise ValueError("Snapshots in this tool require managed instances")
    folder = Path(directory).resolve()
    if not restore:
        folder.mkdir(parents=True, exist_ok=False)
    elif not (folder / "complete").is_file():
        raise ValueError("Missing snapshot completion marker")
    db = Cluster()
    db.recover()
    if restore:
        for i in NODES:
            if db[i].execute("SELECT to_regnamespace('readlab') AS s").fetchone()["s"]:
                raise ValueError("Use a fresh pair of databases for restore")
    db.close()
    for i in NODES:
        args = [
            "-h",
            "127.0.0.1",
            "-p",
            str(PORT + i - 1),
            "-U",
            "readlab",
            "-d",
            "postgres",
            "--no-owner",
            "--no-privileges",
        ]
        file = folder / f"node{i}.dump"
        cmd = (
            [BIN / "pg_restore", *args, "--single-transaction", file]
            if restore
            else [BIN / "pg_dump", *args, "-n", "readlab", "-Fc", "-f", file]
        )
        subprocess.run(
            cmd,
            env=dict(os.environ, PGPASSWORD=(HOME / f"key{i}").read_text()),
            check=True,
        )
    if not restore:
        (folder / "complete").write_text("ReadLab 1\n")
    else:
        for i in NODES:
            db[i].execute("ANALYZE")
        db.close()
