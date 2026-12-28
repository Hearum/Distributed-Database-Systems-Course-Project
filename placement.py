"""Move relations under the writer gate. Only preconfigured endpoints are addressable."""

import hashlib
from time import perf_counter

from cluster import NODES, dc, read_state
from engine import create_role, index_reads

ORDER = {
    "users": "uid",
    "articles": "aid",
    "reads": 'id COLLATE "C"',
    "be_read": "aid",
    "media_config": "root",
    "scores": "grain,period,aid",
    "popular_rank": "grain,period",
}
PART = {1: "grain='daily'", 2: "grain IN ('weekly','monthly')"}


def tables(role):
    if role == 3:
        return ["scores", "popular_rank"]
    return [t for t in ORDER if t != "scores" or role == 1]


def stream(db, table, predicate="true", sink=None):
    """Hash the exact, deterministic COPY representation including field boundaries."""
    query = f"SELECT * FROM {table} WHERE {predicate} ORDER BY {ORDER[table]}"
    digest = hashlib.sha256()
    size = 0
    with db.cursor().copy(f"COPY ({query}) TO STDOUT (FORMAT BINARY)") as src:
        buf = bytearray()
        for block in src:
            buf.extend(block)
            if len(buf) >= 524288:
                digest.update(buf)
                if sink:
                    sink.write(bytes(buf))
                size += len(buf)
                buf.clear()
        digest.update(buf)
        if buf and sink:
            sink.write(bytes(buf))
        size += len(buf)
        count = src.cursor.rowcount
    return {"rows": count, "bytes": size, "sha256": digest.hexdigest()}


def copy_table(src, dst, table, predicate="true"):
    with dst.cursor().copy(f"COPY {table} FROM STDIN (FORMAT BINARY)") as sink:
        sent = stream(src, table, predicate, sink)
    if stream(dst, table, predicate) != sent:
        raise RuntimeError(f"{table} 内容校验失败")
    return dict(table=table, **sent)


def remove_role(db, role):
    # RESTRICT refuses unrecognised dependencies. Never drop an entire database.
    db.execute("DROP TABLE " + ",".join(tables(role)))
    db.execute("DROP SCHEMA readlab RESTRICT")


def relocate(c, role, target, log):
    src, dst = c[role], c.physical(target)
    create_role(dst, role)
    for table in tables(role):
        log.append(copy_table(src, dst, table))
    if role != 3:
        index_reads(dst)
    if role != 2:
        dst.execute("CREATE INDEX best ON scores(grain,period,hits DESC,aid)")
    remove_role(src, role)


def split(c, target, log):
    dst = c.physical(target)
    create_role(dst, 3)
    log.append(copy_table(c[1], dst, "scores"))
    for i in NODES:
        log.append(copy_table(c[i], dst, "popular_rank", PART[i]))
    dst.execute("CREATE INDEX best ON scores(grain,period,hits DESC,aid)")
    for i in NODES:
        c[i].execute("TRUNCATE popular_rank")
    c[1].execute("TRUNCATE scores")


def merge(c, log):
    log.append(copy_table(c[3], c[1], "scores"))
    for i in NODES:
        log.append(copy_table(c[3], c[i], "popular_rank", PART[i]))
    remove_role(c[3], 3)


def change(c, action, slot, target=None):
    """Slot numbers are physical, while the list index is a stable logical role."""
    started = perf_counter()
    before = c.slots.copy()
    after = before.copy()
    replicas = read_state("standbys", {})
    if action == "join":
        slot = before[0]
    if type(slot) is not int or slot not in before:
        raise ValueError("请选择在线数据库编号")
    role = before.index(slot) + 1
    if action == "join":
        if len(before) != 2:
            raise ValueError("排行节点已独立部署")
        after.append(target)
    elif action == "drop":
        if len(before) != 3:
            raise ValueError("须保留两个地区节点，替换节点请用 move")
        last = after.pop()
        if role != 3:
            after[role - 1] = last
    elif action == "move":
        after[role - 1] = target
    else:
        raise ValueError("未知的拓扑操作")
    if action != "join" and str(slot) in replicas:
        raise ValueError("请先解除源节点热备")
    if action != "drop":
        if (
            type(target) is not int
            or target in before
            or any(x["slot"] == target for x in replicas.values())
        ):
            raise ValueError("目标必须为独立空节点")
        dst = c.physical(target)
        info = dst.execute("""SELECT pg_is_in_recovery() AS replica,
            to_regnamespace('readlab') AS occupied, current_setting('max_prepared_transactions')::int AS capacity,
            system_identifier AS sysid FROM pg_control_system()""").fetchone()
        if info["replica"] or info["occupied"] or not info["capacity"]:
            raise ValueError("目标须为启用预备事务且不含 readlab 的可写实例")
        for i in c.nodes:
            if (
                c[i]
                .execute("SELECT system_identifier AS id FROM pg_control_system()")
                .fetchone()["id"]
                == info["sysid"]
            ):
                raise ValueError("目标与当前实例共用复制历史")
    log = []
    with c.transaction(after):
        if action == "join":
            split(c, target, log)
        elif action == "drop":
            merge(c, log)
            if role != 3:
                relocate(c, role, last, log)
        else:
            relocate(c, role, target, log)
    return {
        "action": action,
        "before": before,
        "after": after,
        "before_dc": list(map(dc, before)),
        "after_dc": list(map(dc, after)),
        "copies": log,
        "rows": sum(x["rows"] for x in log),
        "ms": round((perf_counter() - started) * 1000, 3),
    }
