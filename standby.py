"""Physical synchronous replication. A connection error alone never authorizes promotion."""

import os
import subprocess
from pathlib import Path
from time import monotonic, sleep

import psycopg

from cluster import connect, persist, read_state, sync_dir
from dataset import HOME


def identity(db):
    return db.execute("""SELECT system_identifier AS system, current_database() AS name,
        (SELECT oid FROM pg_database WHERE datname=current_database()) AS dbid
        FROM pg_control_system()""").fetchone()


def arm(c, slot, target):
    standbys = read_state("standbys", {})
    if (
        slot not in c.slots
        or target in c.slots
        or str(slot) in standbys
        or any(t["slot"] == target for t in standbys.values())
    ):
        raise ValueError("主备节点编号冲突")
    src = c.physical(slot)
    initial = identity(src)
    sync = src.execute("""SELECT application_name AS app, state, sync_state
        FROM pg_stat_replication""").fetchall()
    if sync != [
        {"app": f"readlab_{target}", "state": "streaming", "sync_state": "sync"}
    ] or src.execute("SHOW synchronous_commit").fetchone()["synchronous_commit"] not in (
        "on",
        "remote_apply",
    ):
        raise ValueError("需要唯一同步流复制连接 readlab_<备库编号> 及同步提交")
    mark = src.execute("SELECT pg_current_wal_flush_lsn() AS pos").fetchone()["pos"]
    with connect(target) as replica:
        if (
            identity(replica) != initial
            or not replica.execute(
                "SELECT pg_is_in_recovery() AND EXISTS(SELECT FROM pg_stat_wal_receiver WHERE status='streaming') AS ok"
            ).fetchone()["ok"]
        ):
            raise ValueError("备库与主库不匹配或没有流复制")
        if replica.execute("SHOW synchronous_standby_names").fetchone()[
            "synchronous_standby_names"
        ]:
            raise ValueError("请在备库清空同步等待配置，避免升主后写入阻塞")
        wait_replay(replica, mark)
    entry = {"slot": target, "identity": initial, "lsn": mark}
    path = os.getenv(f"READLAB_PGDATA{slot}")
    if path:
        directory = src.execute("SHOW data_directory").fetchone()["data_directory"]
        if src.info.host not in ("127.0.0.1", "localhost") or not Path(path).samefile(directory):
            raise ValueError("本机自动切换要求数据目录与运行中主库一致")
        entry["directory"] = str(Path(path).resolve())
    standbys[str(slot)] = entry
    persist(HOME / "standbys", standbys)
    return {"primary": slot, "standby": target, "lsn": mark, "local_watch": bool(path)}


def wait_replay(db, mark):
    deadline = monotonic() + 10
    while monotonic() < deadline:
        if db.execute(
            """SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn
            AND pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()
            AND NOT pg_is_wal_replay_paused() AS ready""",
            (mark,),
        ).fetchone()["ready"]:
            return
        sleep(0.05)
    raise RuntimeError("备库未重放到已接收位置，拒绝切换")


def stopped(slot, entry):
    path = os.getenv(f"READLAB_PGDATA{slot}")
    if not path or str(Path(path).resolve()) != entry.get("directory"):
        return False
    folder = Path(path)
    if not (folder / "PG_VERSION").is_file() or (folder / "postmaster.pid").exists():
        return False
    return (
        subprocess.run(
            ["pg_ctl", "-D", path, "status"], capture_output=True, timeout=3, check=False
        ).returncode
        == 3
    )


def promote(c, slot, fenced=False):
    """Operator has fenced a remote host, or a managed local postmaster has stopped."""
    entry = read_state("standbys", {}).get(str(slot))
    if not entry or slot not in c.slots:
        raise ValueError("没有登记该节点的热备")
    if not fenced and not stopped(slot, entry):
        raise ValueError("未确认旧主已隔离，拒绝升主")
    try:
        probe = connect(slot)
    except psycopg.OperationalError:
        pass
    else:
        probe.close()
        raise ValueError("旧主仍可连接，拒绝升主")
    with connect(entry["slot"]) as replica:
        if (
            identity(replica) != entry["identity"]
            or not replica.execute("SELECT pg_is_in_recovery() AS ok").fetchone()["ok"]
        ):
            raise RuntimeError("备库身份或状态不匹配")
        wait_replay(replica, entry["lsn"])
    c.pending = True
    persist(HOME / "promoting", dict(previous=slot, **entry))
    c.recover()
    return {"previous": slot, "promoted": entry["slot"], "routes": c.slots}


def finish_promotion(c):
    intent = read_state("promoting", None)
    if not intent:
        return
    old, new = intent["previous"], intent["slot"]
    c.close()
    with connect(new) as replica:
        if identity(replica) != intent["identity"]:
            raise RuntimeError("升主目标身份发生变化")
        if replica.execute("SELECT pg_is_in_recovery() AS ok").fetchone()["ok"]:
            wait_replay(replica, intent["lsn"])
            if not replica.execute("SELECT pg_promote(true,10) AS ok").fetchone()["ok"]:
                raise RuntimeError("升主超时，请检查备库")
        if replica.execute("SHOW synchronous_standby_names").fetchone()[
            "synchronous_standby_names"
        ]:
            raise RuntimeError("请清空新主库继承的同步等待配置再恢复")

    def replace(slots):
        return [new if s == old else s for s in slots]

    change = read_state("changing", None)
    if change:
        for k in ("after", "participants"):
            change[k] = replace(change[k])
        persist(HOME / "changing", change)
    persist(HOME / "routes", replace(read_state("routes", c.slots)))
    standbys = read_state("standbys", {})
    standbys.pop(str(old), None)
    persist(HOME / "standbys", standbys)
    (HOME / "promoting").unlink()
    sync_dir()


def disarm(c, slot):
    standbys = read_state("standbys", {})
    if str(slot) not in standbys:
        raise ValueError("未配置热备")
    if (
        c.physical(slot)
        .execute("SHOW synchronous_standby_names")
        .fetchone()["synchronous_standby_names"]
    ):
        raise ValueError("请先在主库关闭同步等待并解除复制")
    if c.physical(slot).execute("SELECT 1 FROM pg_stat_replication").fetchone():
        raise ValueError("请先停止备库")
    standbys.pop(str(slot))
    persist(HOME / "standbys", standbys)
    return {"removed_from": slot}
