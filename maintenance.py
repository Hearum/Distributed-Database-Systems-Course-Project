"""Offline snapshots under the same coordinator lock as load and serve."""

import json
import os
import shutil
import subprocess
from pathlib import Path

import media
from cluster import DATABASE, EXTERNAL, compose, initial
from dataset import HOME

SNAPSHOT_VERSION = "ReadLab 3"


def check_snapshot(folder):
    if not (folder / "complete").is_file():
        raise ValueError("快照缺少完成标记，拒绝恢复")
    version = (folder / "complete").read_text().strip()
    if version != SNAPSHOT_VERSION:
        raise ValueError(f"快照版本不兼容，当前仅支持 {SNAPSHOT_VERSION}，收到 {version!r}")
    for name in ("directory.json", "node1.dump", "node2.dump"):
        if not (folder / name).is_file():
            raise ValueError(f"快照缺少 {name}，拒绝恢复")


def snapshot(db, directory, restore=False):
    folder = Path(directory).resolve()
    if restore:
        check_snapshot(folder)
    db.recover()
    pair = db.base_pair()
    if not restore:
        folder.mkdir(parents=True, exist_ok=False)
    else:
        meta = json.loads((folder / "directory.json").read_text())
        if meta["shards"] != initial((meta["shards"]["Beijing"], meta["shards"]["HongKong"])):
            raise ValueError("不支持此快照的分片布局")
        root = meta["media"]
        for file in media.manifest_paths(root, folder):
            dest = HOME / file.name
            if dest.exists() and dest.read_bytes() != file.read_bytes():
                raise ValueError("已有媒体清单内容冲突")
            if not dest.exists():
                shutil.copyfile(file, dest)
        media.verify(root)
        for i in pair:
            if db[i].execute("SELECT to_regnamespace('readlab') AS s").fetchone()["s"]:
                raise ValueError("Restore requires two empty databases")
    for role, i in enumerate(pair, 1):
        target = folder / f"node{role}.dump"
        args = ["--no-owner", "--no-privileges"]
        if restore:
            args += ["--single-transaction"]
        else:
            args += ["-n", "readlab", "-Fc"]
        tool = "pg_restore" if restore else "pg_dump"
        with target.open("rb" if restore else "xb") as f:
            streams = {"stdin" if restore else "stdout": f}
            if any(EXTERNAL) or os.getenv(f"READLAB_DSN{i}"):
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
                    f"pg{i}",
                    tool,
                    "-U",
                    "readlab",
                    "-d",
                    DATABASE,
                    *args,
                    **streams,
                )
    if not restore:
        for file in media.manifest_paths(db.state["media"]):
            shutil.copyfile(file, folder / file.name)
        (folder / "directory.json").write_text(json.dumps(db.state))
        (folder / "complete").write_text(SNAPSHOT_VERSION + "\n")
    else:
        for i in pair:
            db[i].execute("ANALYZE")
        after = db.next_state()
        after["media"] = root
        db.publish(after)
