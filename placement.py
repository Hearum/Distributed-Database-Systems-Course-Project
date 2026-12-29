"""Move relations under the writer gate. Only preconfigured endpoints are addressable."""

import hashlib
from time import perf_counter

from cluster import dc, persist, read_state, validate
from dataset import HOME
from engine import create_schema, index_reads

ORDER = {
    "users": "uid",
    "articles": "aid",
    "reads": 'id COLLATE "C"',
    "be_read": "aid",
    "scores": "grain,period,aid",
    "popular_rank": "grain,period",
}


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


def inspect(db):
    row = db.execute("""SELECT pg_is_in_recovery() OR current_setting('transaction_read_only')='on' AS replica,
        to_regnamespace('readlab') AS occupied, current_setting('max_prepared_transactions')::int AS capacity,
        system_identifier AS sysid FROM pg_control_system()""").fetchone()
    if row["replica"] or not row["capacity"]:
        raise ValueError("需要支持预备事务的可写主库")
    return row


def upgrade(c):
    """Only after recovery of any legacy decision. Do not redistribute existing rows."""
    from media import manifest_paths

    state = c.next_state()
    roots = []
    for i in c.nodes:
        info = inspect(c[i])
        state["systems"][str(i)] = info["sysid"]
        if i in c.read_nodes and info["occupied"]:
            rows = c[i].execute("SELECT root FROM media_config").fetchall()
            if len(rows) != 1:
                raise ValueError("请核对旧版媒体配置")
            roots.append(rows[0]["root"])
    if not roots:
        if any(
            c[i].execute("SELECT to_regnamespace('readlab') AS n").fetchone()["n"] for i in c.nodes
        ):
            raise ValueError("初始数据库不完整，无法升级")
        c.publish(state)
        return
    if len(roots) != 2 or roots[0] != roots[1]:
        raise ValueError("旧版媒体根路径缺失或不一致")
    if roots[0].startswith("/readlab/"):
        manifest_paths(roots[0])
    state["media"] = roots[0]
    with c.transaction(state):
        for i in c.nodes:
            db = c[i]
            create_schema(db)
            db.execute("""ALTER TABLE users DROP CONSTRAINT IF EXISTS users_region_check,
                 ADD CHECK(region IN ('Beijing','HongKong'));
                 ALTER TABLE articles DROP CONSTRAINT IF EXISTS articles_category_check,
                 ADD CHECK(category IN ('science','technology'));
                 ALTER TABLE popular_rank DROP CONSTRAINT IF EXISTS popular_rank_grain_check,
                 ADD CHECK(grain IN ('daily','weekly','monthly'));
                 DROP TABLE IF EXISTS media_config;
                 CREATE INDEX IF NOT EXISTS best ON scores(grain,period,hits DESC,aid)""")
            index_reads(db)


def filters(units):
    # Only constants from the directory enter COPY. Group a table's predicates before hashing.
    parts = {name: [] for name in ORDER}
    for key in units:
        if key in ("Beijing", "HongKong"):
            test = f"region='{key}'"
            parts["users"].append(test)
            parts["reads"].append(f"uid IN (SELECT uid FROM users WHERE {test})")
        elif key in ("science1", "science2", "technology"):
            category = "science" if key.startswith("science") else "technology"
            test = f"category='{category}'"
            parts["articles"].append(test)
            parts["be_read"].append(f"aid IN (SELECT aid FROM articles WHERE {test})")
        elif key == "scores":
            parts["scores"].append("true")
        elif key in ("daily", "weekly", "monthly"):
            parts["popular_rank"].append(f"grain='{key}'")
        else:
            raise ValueError("未知分片")
    return {k: " OR ".join(v) for k, v in parts.items() if v}


def owned(c, slot):
    return [k for k, i in c.shards.items() if i == slot]


def check_empty(db):
    if db.execute("SELECT to_regnamespace('readlab') AS n").fetchone()["n"]:
        for name in ORDER:
            if (
                db.execute("SELECT to_regclass(%s) AS t", (f"readlab.{name}",)).fetchone()["t"]
                and db.execute(f"SELECT 1 FROM {name} LIMIT 1").fetchone()
            ):
                raise ValueError("节点仍有业务数据")


def check_id(slot):
    if type(slot) is not int or not 1 <= slot <= 999:
        raise ValueError("节点编号应为 1 到 999 的整数")


def change(c, action, slot=None, target=None, *, units=None, version=None, site=None):
    started = perf_counter()
    if c.pending:
        c.recover()
    if version is not None and version != c.state["version"]:
        raise ValueError("分片目录已变更，请刷新后重试")
    after = c.next_state()
    pairs = read_state("standbys", {})
    backups = {v["slot"] for v in pairs.values()}
    blocked = backups | set(map(int, read_state("fenced", {})))
    log = []
    before = c.shards.copy()
    if action == "join":
        check_id(target)
        if target in c.registered or target in blocked:
            raise ValueError("不能重复注册或使用隔离节点")
        info = inspect(c[target])
        if info["sysid"] in c.state["systems"].values():
            raise ValueError("目标与当前节点共用复制历史")
        check_empty(c[target])
        site = site or dc(target)
        if not isinstance(site, str) or not site.strip() or len(site) > 64:
            raise ValueError("无效的数据中心名称")
        after["sites"][str(target)] = site.strip()
        after["systems"][str(target)] = info["sysid"]
        c.publish(after)
        # Registration is not a lease on this connection. An empty node can
        # restart before it is asked to receive its first shard.
        c.close()
    elif action == "drop":
        check_id(slot)
        if slot not in c.registered or owned(c, slot) or str(slot) in pairs or slot in backups:
            raise ValueError("请先迁空分片并解除主备关系")
        if slot not in blocked:
            check_empty(c[slot])
        after["sites"].pop(str(slot))
        after["systems"].pop(str(slot), None)
        c.publish(after)
        c.close()
    elif action in ("move", "migrate"):
        check_id(slot)
        check_id(target)
        if action == "move":
            units = owned(c, slot)
        if (
            not isinstance(units, list)
            or not units
            or len(units) != len(set(units))
            or not set(units) <= set(owned(c, slot))
        ):
            raise ValueError("请选择源节点实际持有的分片")
        if target == slot or target not in c.registered or {slot, target} & blocked:
            raise ValueError("目标须为另一个已注册的可写节点")
        after["shards"].update(dict.fromkeys(units, target))
        validate(after)
        src, dst = c[slot], c[target]
        for i in (slot, target):
            if inspect(c[i])["sysid"] != after["systems"][str(i)]:
                raise ValueError("数据库身份不匹配")
        tests = filters(units)
        with c.transaction(after, [slot, target]):
            if target not in c.nodes:
                check_empty(dst)
                create_schema(dst)
                index_reads(dst)
                dst.execute("CREATE INDEX IF NOT EXISTS best ON scores(grain,period,hits DESC,aid)")
            for name, where in tests.items():
                log.append(copy_table(src, dst, name, where))
            for name, where in reversed(tests.items()):
                src.execute(f"DELETE FROM {name} WHERE {where}")
    else:
        raise ValueError("未知的拓扑操作")
    result = {
        "action": action,
        "source": slot,
        "target": target,
        "units": units,
        "before": before,
        "after": c.shards,
        "version": c.state["version"],
        "copies": log,
        "rows": sum(x["rows"] for x in log),
        "bytes": sum(x["bytes"] for x in log),
        "ms": round((perf_counter() - started) * 1000, 3),
    }
    if log:
        result.update(
            before_dc=c.site(slot), after_dc=c.site(target), cross_dc=c.site(slot) != c.site(target)
        )
        persist(HOME / "last_migration", result)
    return result


def manage(
    c,
    action,
    slot=None,
    target=None,
    *,
    units=None,
    version=None,
    site=None,
    standby=None,
    with_standby=False,
    fenced=False,
    reseed=False,
):
    import docker_admin as docker
    from standby import bind, disarm, pairs, switch

    if version is not None and version != c.state["version"]:
        raise ValueError("分片目录已变更，请刷新")
    if action not in ("join",):
        check_id(slot)
    if action in ("switchover", "promote"):
        return switch(c, slot, planned=action == "switchover", fenced=fenced)
    if action == "arm":
        return bind(c, slot, target, reseed=reseed)
    if action == "disarm":
        return disarm(c, slot)
    if action == "reset-empty":
        if (
            not docker.guard(slot).exists()
            or owned(c, slot)
            or str(slot) in pairs()
            or any(e["slot"] == slot for e in pairs().values())
        ):
            raise ValueError("只允许重新初始化已隔离、无主备绑定的空节点")
        c.close()
        docker.seed(slot, slot, reset=True)
        if slot in c.registered:
            after = c.next_state()
            after["systems"][str(slot)] = inspect(c[slot])["sysid"]
            c.publish(after)
            return {"empty": slot}
        return change(c, "join", target=slot, site=site)
    if action == "drop" and with_standby:
        if owned(c, slot):
            raise ValueError("请先迁空分片")
        standby = disarm(c, slot)["standby"]
        change(c, "drop", standby)
    result = change(c, action, slot, target, units=units, version=None, site=site)
    if action == "join" and standby is not None:
        if standby not in c.registered:
            change(c, "join", target=standby)
        result["pair"] = bind(c, target, standby)
        result["version"] = c.state["version"]
    return result
