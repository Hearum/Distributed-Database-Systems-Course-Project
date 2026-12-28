"""Offline snapshots under the same coordinator lock as load and serve."""

import os
import subprocess
from pathlib import Path

from cluster import DATABASE, EXTERNAL, NODES, compose


def snapshot(db, directory, restore=False):
    folder = Path(directory).resolve()
    db.recover()
    if db.nodes != NODES:
        raise ValueError("双库快照要求先收回独立排行节点")
    if not restore:
        folder.mkdir(parents=True, exist_ok=False)
    else:
        if not (folder / "complete").is_file():
            raise ValueError("Missing snapshot completion marker")
        for i in NODES:
            if db[i].execute("SELECT to_regnamespace('readlab') AS s").fetchone()["s"]:
                raise ValueError("Restore requires two empty databases")
    for i in NODES:
        target = folder / f"node{i}.dump"
        args = ["--no-owner", "--no-privileges"]
        if restore:
            args += ["--single-transaction"]
        else:
            args += ["-n", "readlab", "-Fc"]
        tool = "pg_restore" if restore else "pg_dump"
        with target.open("rb" if restore else "xb") as f:
            streams = {"stdin" if restore else "stdout": f}
            if any(EXTERNAL) or os.getenv(f"READLAB_DSN{db.slots[i - 1]}"):
                # Keep credentials out of process arguments.
                info = db[i].info
                env = dict(
                    os.environ,
                    PGHOST=info.host,
                    PGPORT=str(info.port),
                    PGUSER=info.user,
                    PGPASSWORD=info.password,
                    PGDATABASE=info.dbname,
                )
                subprocess.run([tool, "-d", info.dbname, *args], env=env, check=True, **streams)
            else:
                compose(
                    "exec",
                    "-T",
                    f"pg{db.slots[i - 1]}",
                    tool,
                    "-U",
                    "readlab",
                    "-d",
                    DATABASE,
                    *args,
                    **streams,
                )
    if not restore:
        (folder / "complete").write_text("ReadLab 2\n")
    else:
        for i in NODES:
            db[i].execute("ANALYZE")
