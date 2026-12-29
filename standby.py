"""Synchronous replication. A timeout alone never authorizes promotion."""

import logging
import subprocess
from contextlib import contextmanager
from threading import Event, RLock, Thread
from time import monotonic, sleep, time

import psycopg
from psycopg import sql

import docker_admin as docker
from cluster import (
    Cluster,
    connect,
    dc,
    directory,
    exclusive,
    persist,
    read_state,
    sync_dir,
)
from dataset import HOME
from placement import check_empty, check_id, owned

PROBE_ERRORS = (
    OSError,
    psycopg.Error,
    ValueError,
    RuntimeError,
    subprocess.SubprocessError,
)
lock = RLock()
failures = {}
RETRY_SECONDS = 15
log = logging.getLogger(__name__)


def pairs():
    return read_state("standbys", {})


def identity(db):
    return db.execute("""SELECT system_identifier AS system, current_database() AS name,
        (SELECT oid FROM pg_database WHERE datname=current_database()) AS dbid
        FROM pg_control_system()""").fetchone()


def mark(db):
    return db.execute("SELECT pg_current_wal_flush_lsn() AS pos").fetchone()["pos"]


def wait_replay(replica, lsn, seconds=10):
    deadline = monotonic() + seconds
    while True:
        if replica.execute(
            """SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn
           AND pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()
           AND NOT pg_is_wal_replay_paused() AS ok""",
            (lsn,),
        ).fetchone()["ok"]:
            return
        if monotonic() > deadline:
            raise RuntimeError("热备日志尚未追平")
        sleep(0.05)


def update(i, entry, state, reason, **updates):
    with lock:
        entries = pairs()
        value = dict(
            entry,
            **updates,
            state=state,
            reason=reason,
            changed=time(),
            eligible=state == "sync",
        )
        entries[str(i)] = value
        persist(HOME / "standbys", entries)
        return value


def check_primary(i, e):
    with connect(i, monitor=True) as db:
        if (
            identity(db) != e["identity"]
            or db.execute("""SELECT pg_is_in_recovery() OR
                current_setting('transaction_read_only')='on' AS r""").fetchone()["r"]
        ):
            raise RuntimeError("主库身份不匹配")
        return replication(db, e)


def replication(db, e):
    return db.execute(
        """SELECT r.state,r.sync_state,
        pg_wal_lsn_diff(pg_current_wal_flush_lsn(), r.replay_lsn)::bigint AS lag,
        r.replay_lsn, s.wal_status,s.safe_wal_size,
        current_setting('synchronous_standby_names') AS target,
        current_setting('synchronous_commit') AS durability
        FROM (VALUES(1)) v(n) LEFT JOIN pg_replication_slots s ON s.slot_name=%s
        LEFT JOIN pg_stat_replication r ON r.application_name=%s AND (s.active_pid=r.pid OR %s)""",
        (f"readlab_{e['slot']}", f"readlab_{e['slot']}", not e.get("managed")),
    ).fetchone()


def set_sync(db, name):
    # Management connection only. Releasing replication waits cannot take the writer gate.
    db.execute("SET synchronous_commit=local")
    db.execute(sql.SQL("ALTER SYSTEM SET synchronous_standby_names={}").format(sql.Literal(name)))
    db.execute("SELECT pg_reload_conf()")
    deadline = monotonic() + 4
    while (
        db.execute("SHOW synchronous_standby_names").fetchone()["synchronous_standby_names"] != name
    ):
        if monotonic() > deadline:
            raise RuntimeError("同步等待配置未生效")
        sleep(0.05)
    db.execute("RESET synchronous_commit")


def synchronized(row):
    return (
        row["state"] == "streaming"
        and row["sync_state"] == "sync"
        and row["durability"] in ("on", "remote_apply")
    )


def restore_sync(i, entry, initial=False):
    """Called at startup or under the exclusive gate after draining all writes."""
    target = entry["slot"]
    with connect(i, monitor=True) as db, connect(target, monitor=True) as replica:
        if identity(db) != entry["identity"] or identity(replica) != entry["identity"]:
            raise RuntimeError("主备数据库身份不匹配")
        if not replica.execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"]:
            raise RuntimeError("目标不在恢复中")
        if replica.execute("SHOW synchronous_standby_names").fetchone()[
            "synchronous_standby_names"
        ]:
            raise RuntimeError("备库不能继承同步等待目标")
        deadline = monotonic() + (15 if initial else 3)
        while replication(db, entry)["state"] != "streaming":
            if monotonic() > deadline:
                raise RuntimeError("未建立流复制")
            sleep(0.1)
        entry = update(i, entry, "verifying", "正在核对主备同步位置")
        try:
            if entry.get("managed"):
                set_sync(db, f"readlab_{target}")
            while not synchronized(replication(db, entry)):
                if monotonic() > deadline:
                    raise RuntimeError("同步复制尚未生效")
                sleep(0.1)
            if db.execute("SELECT count(*) AS n FROM pg_stat_replication").fetchone()["n"] != 1:
                raise RuntimeError("需要唯一复制连接")
            lsn = mark(db)
            wait_replay(replica, lsn, seconds=10 if initial else 1)
            if not synchronized(replication(db, entry)):
                raise RuntimeError("同步状态已变化")
            update(i, entry, "sync", "已验证同步复制", lsn=lsn, retry_at=0)
            failures.pop(i, None)
        except BaseException:
            update(i, entry, "degraded", "同步验证未完成")
            if entry.get("managed"):
                set_sync(db, "")
            raise


def bind(c, slot, target, initial=False, reseed=False):
    check_id(slot)
    check_id(target)
    with lock:
        current = pairs()
        bound = {int(k) for k in current} | {e["slot"] for e in current.values()}
        if (
            slot == target
            or slot not in c.registered
            or slot in bound
            or target in bound
            or owned(c, target)
            or docker.guard(slot).exists()
        ):
            raise ValueError("主备节点编号冲突、级联复制或备库非空")
        source = identity(c[slot])
        if c.state["systems"].get(str(slot)) != source["system"]:
            raise ValueError("复制源身份不匹配")
        managed = docker.managed(slot) and docker.managed(target)
        if managed:
            if not initial and not reseed:
                if target not in c.registered or docker.guard(target).exists():
                    raise ValueError("请先注册空节点，隔离节点需明确重建")
                check_empty(c[target])
            if reseed and not docker.guard(target).exists():
                raise ValueError("只能重建已隔离的原主或原热备")
            c.close()
            docker.seed(slot, target, initial)
        else:
            with connect(target) as replica:
                if (
                    identity(replica) != source
                    or not replica.execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"]
                ):
                    raise ValueError("外部备库身份或状态不匹配")
        after = c.next_state()
        after["sites"].setdefault(str(target), dc(target))
        after["systems"][str(target)] = source["system"]
        c.publish(after)
        e = {
            "slot": target,
            "identity": source,
            "managed": managed,
            "lsn": mark(c[slot]),
        }
        if managed:
            e.update(
                primary_id=docker.require(slot)["id"],
                standby_id=docker.require(target)["id"],
            )
        update(slot, e, "catching", "建立复制")
        restore_sync(slot, e, True)
        return {"primary": slot, "standby": target, "state": "sync"}


def disarm(c, slot):
    with lock:
        e = pairs().get(str(slot))
        if not e:
            raise ValueError("未配置热备")
        target = e["slot"]
        if e.get("state") != "detaching":
            e = update(
                slot,
                e,
                "detaching",
                "管理员解除热备",
                detach_version=c.state["version"] + 1,
            )
        with connect(slot) as db:
            if (
                identity(db) != e["identity"]
                or db.execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"]
            ):
                raise RuntimeError("解除热备时主库身份或角色不匹配")
            if e.get("managed"):
                if db.execute("SHOW synchronous_standby_names").fetchone()[
                    "synchronous_standby_names"
                ]:
                    set_sync(db, "")
                info = docker.require(target, e["standby_id"])
                docker.fence(
                    target,
                    "已解除热备",
                    stop=info["status"] not in ("exited", "dead", "created"),
                )
                db.execute(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=%s AND NOT active",
                    (f"readlab_{target}",),
                )
                if db.execute(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s",
                    (f"readlab_{target}",),
                ).fetchone():
                    raise RuntimeError("复制槽仍在使用，等待解除热备")
            elif (
                db.execute("SHOW synchronous_standby_names").fetchone()["synchronous_standby_names"]
                or db.execute("SELECT 1 FROM pg_stat_replication").fetchone()
            ):
                raise ValueError("外部数据库请先停止同步等待和复制")
        if c.state["version"] < e.get("detach_version", c.state["version"] + 1):
            c.publish(c.next_state())
        entries = pairs()
        entries.pop(str(slot))
        persist(HOME / "standbys", entries)
        failures.pop(slot, None)
        c.close()
        return {"removed_from": slot, "standby": target}


def check_pair(i, restore=False):
    with lock:
        e = pairs().get(str(i))
        if not e or not e.get("managed"):
            return
        row = check_primary(i, e)
        if e.get("state") == "detaching":
            # The coordinator finishes fencing and slot cleanup under the writer gate.
            if row["target"]:
                with connect(i, monitor=True) as db:
                    set_sync(db, "")
            return
        if e["state"] == "sync" and synchronized(row):
            failures.pop(i, None)
            return
        if e["state"] == "sync":
            failures[i] = failures.get(i, 0) + 1
            if failures[i] < 2:
                return
            e = update(i, e, "degraded", "同步复制持续中断")
            failures.pop(i, None)
        if row["target"]:
            with connect(i, monitor=True) as db:
                set_sync(db, "")
        if row["wal_status"] in ("lost", "unreserved", None):
            if e["state"] != "reseed":
                update(i, e, "reseed", "复制槽或所需 WAL 不可用")
        elif row["state"] == "streaming":
            if e.get("retry_at", 0) > time():
                return
            if e["state"] != "catching":
                e = update(i, e, "catching", "热备正在重放 WAL")
            if restore and row["lag"] is not None and row["lag"] < 1048576:
                try:
                    restore_sync(i, e)
                except PROBE_ERRORS as exc:
                    reason = f"恢复同步失败：{str(exc).splitlines()[0] if str(exc) else type(exc).__name__}"
                    update(i, e, "degraded", reason, retry_at=time() + RETRY_SECONDS)
                    # Never admit writes merely because the replica failed verification.
                    # Reconnect and verify the primary and its effective wait policy.
                    if check_primary(i, e)["target"]:
                        with connect(i, monitor=True) as db:
                            set_sync(db, "")
                        if check_primary(i, e)["target"]:
                            raise RuntimeError(f"PG{i} 未能解除同步等待") from exc
                    log.warning("PG%d %s，%d 秒后重试", i, reason, RETRY_SECONDS)
        elif e["state"] not in ("degraded", "reseed"):
            update(i, e, "degraded", "等待热备重新连接")


def probe(stop):
    while not stop.wait(0.5):
        for key in pairs():
            try:
                check_pair(int(key))
            except PROBE_ERRORS:
                # Primary failure is handled separately under the exclusive gate.
                continue


@contextmanager
def protection(c):
    stop = Event()
    worker = Thread(target=probe, args=(stop,), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()


@contextmanager
def coordinator():
    """For standalone scripts that may finish prepared branches before reading."""
    with exclusive():
        db = Cluster()
        try:
            with protection(db):
                preflight(db)
                db.recover()
                yield db
        finally:
            db.close()


def stopped(i, entry):
    if not entry.get("managed"):
        return False
    return docker.require(i, entry["primary_id"])["status"] in (
        "exited",
        "dead",
        "created",
    )


def check_offline(i):
    try:
        with connect(i):
            raise RuntimeError("旧主仍然可连接")
    except psycopg.OperationalError:
        pass


def switch(c, i, planned=False, fenced=False, *, defer_recovery=False):
    with lock:
        e = pairs().get(str(i))
        if not e or not e.get("eligible", False):
            raise ValueError("热备没有接管资格")
        if read_state("promoting", None):
            raise RuntimeError("切换尚未完成")
        target = e["slot"]
        if e.get("managed"):
            docker.require(target, e["standby_id"])
        if planned:
            if c.pending or c.change.exists() or c.decision.exists() or not e.get("managed"):
                raise ValueError("计划切换需要受管、无未决事务的同步主备")
            docker.require(i, e["primary_id"])
            if not synchronized(check_primary(i, e)):
                raise ValueError("复制未同步")
            e["lsn"] = mark(c[i])
        else:
            if not (stopped(i, e) or (not e.get("managed") and fenced)):
                raise RuntimeError("无法确认旧主已隔离")
            check_offline(i)
        with connect(target) as db:
            if (
                identity(db) != e["identity"]
                or not db.execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"]
            ):
                raise ValueError("备库身份或状态不匹配")
            wait_replay(db, e["lsn"])
        c.pending = True
        # Store absolute versions before fencing. Replaying the same intent cannot
        # increment them again, even for an empty primary with no shard changes.
        version = c.state["version"] + 1
        after = read_state("changing", {}).get("after")
        unpublished = isinstance(after, dict) and after["version"] > c.state["version"]
        persist(
            HOME / "promoting",
            dict(
                previous=i,
                planned=planned,
                started=time(),
                version=version,
                after_version=version + int(unpublished),
                **e,
            ),
        )
        finish_promotion(c)
    if not defer_recovery:
        c.recover()
    if planned:
        bind(c, target, i, reseed=True)
    return {"previous": i, "promoted": target, "shards": c.shards}


def remap(raw, old, new, version=None):
    state = directory(raw)
    if old in state["shards"].values() or str(new) not in state["sites"]:
        state["shards"] = {k: new if v == old else v for k, v in state["shards"].items()}
        state["sites"].setdefault(str(new), dc(new))
        if str(old) in state["systems"]:
            state["systems"][str(new)] = state["systems"][str(old)]
        if state["version"] and version is None:
            state["version"] += 1
    if version is not None:
        state["version"] = version
    return state


def finish_promotion(c):
    with lock:
        intent = read_state("promoting", None)
        if not intent:
            return
        old, new = intent["previous"], intent["slot"]
        c.close()
        if intent.get("managed"):
            docker.require(old, intent["primary_id"])
            docker.require(new, intent["standby_id"])
            docker.fence(old, "已切换至 PG" + str(new), stop=intent["planned"])
            if not stopped(old, intent):
                raise RuntimeError("旧主未停止")
        check_offline(old)
        with connect(new) as replica:
            if identity(replica) != intent["identity"]:
                raise RuntimeError("升主实例身份已变更")
            if replica.execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"]:
                wait_replay(replica, intent["lsn"])
                if not replica.execute("SELECT pg_promote(true,10) AS ok").fetchone()["ok"]:
                    raise RuntimeError("升主超时")
            if replica.execute("SHOW synchronous_standby_names").fetchone()[
                "synchronous_standby_names"
            ]:
                raise RuntimeError("新主库存在残留同步等待目标")
        change = read_state("changing", None)
        if change:
            change["participants"] = [new if i == old else i for i in change["participants"]]
            change["after"] = remap(change["after"], old, new, intent.get("after_version"))
            persist(HOME / "changing", change)
        c.publish(remap(read_state("routes", None), old, new, intent.get("version")))
        entries = pairs()
        entries.pop(str(old), None)
        persist(HOME / "standbys", entries)
        persist(
            HOME / "last_switch",
            {
                "previous": old,
                "promoted": new,
                "planned": intent.get("planned", False),
                "at": time(),
                "ms": round(max(0, time() - intent.get("started", time())) * 1000, 2),
            },
        )
        (HOME / "promoting").unlink()
        sync_dir()


def preflight(c, *, allow_offline=False):
    """May run before any business connection or pool has been created."""
    finish_promotion(c)
    c.reload()
    unavailable = set()
    for key, e in pairs().items():
        i = int(key)
        try:
            if e.get("state") == "detaching":
                disarm(c, i)
                continue
            check_pair(i, restore=True)
            # A short CLI command can exit before the next background probe.
            # Confirm suspected loss here, before touching any prepared branches.
            if failures.get(i) == 1:
                sleep(0.3)
                check_pair(i, restore=True)
        except PROBE_ERRORS as probe_error:
            error = probe_error
            # Re-read eligibility after probing. A failed probe can have revoked it.
            current = pairs().get(key, {})
            try:
                if current.get("eligible") and stopped(i, current):
                    switch(c, i, defer_recovery=True)
                    continue
            except PROBE_ERRORS as exc:
                error = exc
            if read_state("promoting", None) or i in read_state("changing", {}).get(
                "participants", []
            ):
                raise error
            if i in c.nodes:
                if not allow_offline or c.decision.exists() or c.change.exists():
                    raise error
                unavailable.add(i)
            log.warning("PG%d 暂不可用 %s", i, error)
    c.reload()
    return unavailable
