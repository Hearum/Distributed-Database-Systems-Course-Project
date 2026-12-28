"""Application operations. Call under a single coordinator lock."""

import os
import time
import uuid
from datetime import date
from time import perf_counter

import psycopg

import media
from cluster import NODES, dc, read_state
from engine import (
    GRAINS,
    REGION,
    TABLES,
    adjust,
    rebuild,
    refresh_article,
    region_node,
    windows,
)
from planner import browse, num
from runtime import Query, ms


def find(c, table, key, value):
    for i in NODES:
        row = c[i].execute(f"SELECT * FROM {table} WHERE {key}=%s", (value,)).fetchone()
        if row:
            return i, row
    return None, None


def by_aid(c, aid):
    return c[2].execute("SELECT * FROM articles WHERE aid=%s", (aid,)).fetchone()


def merge(old, obj, fields, defaults):
    row = (old or defaults).copy()
    for key in fields.split():
        if key in obj:
            row[key] = obj[key]
    return row


def insert(c, i, table, row):
    # Keys are fixed by the schema/defaults, never taken directly from client input.
    names = ",".join(row)
    values = ",".join(["%s"] * len(row))
    c[i].execute(f"INSERT INTO {table} ({names}) VALUES ({values})", tuple(row.values()))


def validate_mode(mode, old):
    if mode == "insert" and old:
        raise ValueError("编号已存在，请使用修改或更换编号")
    if mode == "update" and not old:
        raise ValueError("未找到要修改的记录")
    if mode not in ("insert", "update"):
        raise ValueError("操作类型错误")


def mutate(c, obj):
    table, mode = obj["table"], obj["mode"]
    ts = int(time.time() * 1000)
    with c.transaction():
        if table == "users":
            uid = num(obj["uid"])
            src, old = find(c, "users", "uid", uid)
            validate_mode(mode, old)
            row = merge(
                old,
                obj,
                "name gender email phone dept grade language region role prefer_tags obtained_credits",
                {
                    "uid": uid,
                    "id": f"u{uid}",
                    "ts": ts,
                    "name": f"user{uid}",
                    "gender": "",
                    "email": "",
                    "phone": "",
                    "dept": "",
                    "grade": "",
                    "language": "zh",
                    "region": "Beijing",
                    "role": "",
                    "prefer_tags": "",
                    "obtained_credits": 0,
                },
            )
            dest = region_node(row["region"])
            row["region"] = REGION[dest]
            if not row["name"].strip():
                raise ValueError("姓名不能为空")
            moved = 0
            if src == dest:
                fields = [k for k in row if k not in ("uid", "id", "ts")]
                updates = ",".join(f"{k}=%s" for k in fields)
                c[src].execute(
                    f"UPDATE users SET {updates} WHERE uid=%s",
                    [row[k] for k in fields] + [uid],
                )
            else:
                insert(c, dest, "users", row)
                if src:
                    events = (
                        c[src]
                        .execute("DELETE FROM reads WHERE uid=%s RETURNING *", (uid,))
                        .fetchall()
                    )
                    moved = len(events)
                    with c[dest].cursor().copy("COPY reads FROM STDIN") as copy:
                        for e in events:
                            copy.write_row(tuple(e.values()))
                    c[src].execute("DELETE FROM users WHERE uid=%s", (uid,))
            return {"record": row, "nodes": [dest], "moved": moved}
        if table == "articles":
            aid = num(obj["aid"])
            old = by_aid(c, aid)
            validate_mode(mode, old)
            row = merge(
                old,
                obj,
                "title category abstract article_tags authors language body_file image video",
                {
                    "aid": aid,
                    "id": f"a{aid}",
                    "ts": ts,
                    "title": f"title{aid}",
                    "category": "science",
                    "abstract": "",
                    "article_tags": "",
                    "authors": "",
                    "language": "zh",
                    "body_file": "",
                    "image": "",
                    "video": "",
                },
            )
            if row["category"] not in ("science", "technology") or not row["title"].strip():
                raise ValueError("请填写标题和有效的文章分类")
            if any(k in obj for k in ("body_file", "image", "video")):
                root = media_root(c)
                for name in [row["body_file"], row["video"], *row["image"].split(",")]:
                    if name:
                        try:
                            media.size(media.remote_name(root, aid, name))
                        except FileNotFoundError:
                            raise ValueError("媒体文件不存在") from None
            dests = NODES if row["category"] == "science" else [2]
            for i in NODES:
                if old and (i == 2 or old["category"] == "science"):
                    c[i].execute("DELETE FROM articles WHERE aid=%s", (aid,))
                if i in dests:
                    insert(c, i, "articles", row)
            refresh_article(c, aid)
            return {"record": row, "nodes": dests}
        if table != "reads":
            raise ValueError("表名错误")
        rid = str(obj.get("id") or "r" + uuid.uuid4().hex)
        src, old = find(c, "reads", "id", rid)
        validate_mode(mode, old)
        row = merge(
            old,
            obj,
            "uid aid ts duration agreed commented shared detail",
            {
                "id": rid,
                "ts": ts,
                "duration": 1,
                "agreed": False,
                "commented": False,
                "shared": False,
                "detail": "",
            },
        )
        uid, aid = row["uid"], row["aid"] = num(row["uid"]), num(row["aid"])
        dest, user = find(c, "users", "uid", uid)
        if not user or not by_aid(c, aid):
            raise ValueError("用户或文章不存在")
        row["ts"] = int(row["ts"])
        if not 0 <= row["ts"] < 4102444800000:
            raise ValueError("时间戳须为 1970 至 2099 年的 Unix 毫秒")
        if old:
            c[src].execute("DELETE FROM reads WHERE id=%s", (rid,))
        insert(c, dest, "reads", row)
        adjust(c, old, row)
        return {"record": row, "nodes": [dest], "periods": windows(row["ts"])}


def media_root(c):
    return c[2].execute("SELECT root FROM media_config").fetchone()["root"]


def details(c, ids):
    q = c if isinstance(c, Query) else Query(c)
    sql = """SELECT a.*,b.read_num,b.comment_num,b.agree_num,b.share_num
             FROM articles a JOIN be_read b USING(aid) WHERE a.aid=ANY(%s)"""
    result = {r["aid"]: r for r in q.select(2, sql, (ids,), tag="details")}
    if os.getenv("READLAB_RELATIONAL_ONLY") == "1":
        for row in result.values():
            row.update(image="", video="", body_file="", relational_only=True)
    return result


def ranking(c, grain, day):
    if grain not in GRAINS:
        raise ValueError("无效时间粒度")
    q = c if isinstance(c, Query) else Query(c)
    period = windows(date.fromisoformat(day))[grain]
    part = q.select(
        q.cluster.rank(grain),
        "SELECT article_aids,hits FROM popular_rank WHERE grain=%s AND period=%s",
        (grain, period),
        tag="ranking",
    )
    rows = []
    if part:
        row = part[0]
        full = details(q, row["article_aids"])
        t = perf_counter()
        rows = [
            dict(full[a], hits=h) for a, h in zip(row["article_aids"], row["hits"], strict=True)
        ]
        q.event["merge_ms"] = ms(t)
    return {"rows": rows, "period": period, "grain": grain, "source": q.cluster.rank(grain)}


def article(c, aid):
    q = c if isinstance(c, Query) else Query(c)
    a = details(q, [aid]).get(aid)
    if not a:
        raise ValueError("文章不存在")
    root = q.select(2, "SELECT root FROM media_config", tag="media")[0]["root"]
    a["preview"] = bool(a["video"])
    a["body"] = a["abstract"]
    if a["body_file"]:
        try:
            with media.read(media.remote_name(root, aid, a["body_file"])) as response:
                raw = response.content
            try:
                a["body"] = raw.decode("utf8")
            except UnicodeDecodeError:
                a["body"] = raw.decode("cp1252", errors="replace")
        except FileNotFoundError:
            a["missing_body"] = True
    return a


def dispatch(q, path, params):
    if path == "browse":
        return browse(q, params)
    if path == "rank":
        return ranking(q, params["grain"], params["day"])
    if path == "article":
        return article(q, num(params["aid"]))
    if path == "dates":
        return q.select(
            q.cluster.rank("daily"),
            "SELECT min(period) AS first,max(period) AS last FROM popular_rank WHERE grain='daily'",
            tag="dates",
        )[0]
    if path == "save":
        return mutate(q.cluster, params)
    if path == "rebuild":
        with q.cluster.transaction():
            rebuild(q.cluster)
        return {"ok": True}
    raise ValueError("Unknown endpoint")


def status(c):
    out = []
    standbys = read_state("standbys", {})
    for i in c.nodes:
        slot = c.slots[i - 1]
        identity = {"i": i, "slot": slot, "dc": dc(slot), "region": REGION.get(i, "Rank")}
        try:
            db = c[i]
            info = db.execute("""SELECT inet_server_addr() AS host,inet_server_port() AS port,
                current_setting('server_version') AS version,
                pg_database_size(current_database()) AS bytes,numbackends AS sessions,
                xact_commit AS commits,xact_rollback AS rollbacks,blks_read AS disk,blks_hit AS cache,
                tup_inserted AS inserted,tup_updated AS updated,tup_deleted AS deleted,
                pg_postmaster_start_time() AS started
                FROM pg_stat_database WHERE datname=current_database()""").fetchone()
            info["tables"] = {
                t: db.execute(f"SELECT count(*) AS n FROM {t}").fetchone()["n"]
                for t in (TABLES if i != 3 else ("popular_rank",))
            }
            info["scores"] = (
                db.execute("SELECT count(*) AS n FROM scores").fetchone()["n"]
                if i == c.scores
                else 0
            )
            if str(slot) in standbys:
                info["standby"] = standbys[str(slot)]["slot"]
                info["replication"] = db.execute(
                    """SELECT state, sync_state,
                    pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint AS lag
                    FROM pg_stat_replication WHERE application_name=%s""",
                    (f"readlab_{info['standby']}",),
                ).fetchone()
            info.update(online=True, **identity)
            out.append(info)
        except psycopg.Error:
            out.append(dict(online=False, **identity))
    return {"nodes": out, "pending": c.pending}
