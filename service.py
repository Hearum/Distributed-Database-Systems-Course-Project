"""Application operations. Call under a single coordinator lock."""

from datetime import date
from pathlib import Path
import time
import uuid
import psycopg
from cluster import NODES
from dataset import DATA
from engine import (
    REGION,
    TABLES,
    GRAINS,
    region_node,
    node,
    windows,
    refresh_article,
    adjust,
)


def num(x):
    v = int(x)
    if not 0 <= v <= 2147483647:
        raise ValueError("编号或数值超出非负整数范围")
    return v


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
    c[i].execute(
        f"INSERT INTO {table} ({names}) VALUES ({values})", tuple(row.values())
    )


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
                dict(
                    uid=uid,
                    id=f"u{uid}",
                    ts=ts,
                    name=f"user{uid}",
                    gender="",
                    email="",
                    phone="",
                    dept="",
                    grade="",
                    language="zh",
                    region="Beijing",
                    role="",
                    prefer_tags="",
                    obtained_credits=0,
                ),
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
            return dict(record=row, nodes=[dest], moved=moved)
        if table == "articles":
            aid = num(obj["aid"])
            old = by_aid(c, aid)
            validate_mode(mode, old)
            row = merge(
                old,
                obj,
                "title category abstract article_tags authors language body_file image video",
                dict(
                    aid=aid,
                    id=f"a{aid}",
                    ts=ts,
                    title=f"title{aid}",
                    category="science",
                    abstract="",
                    article_tags="",
                    authors="",
                    language="zh",
                    body_file="",
                    image="",
                    video="",
                ),
            )
            if (
                row["category"] not in ("science", "technology")
                or not row["title"].strip()
            ):
                raise ValueError("请填写标题和有效的文章分类")
            for name in [row["body_file"], row["video"], *row["image"].split(",")]:
                if name and (
                    Path(name).name != name
                    or not (DATA / "articles" / f"article{aid}" / name).is_file()
                ):
                    raise ValueError("媒体文件不存在")
            dests = NODES if row["category"] == "science" else [2]
            for i in NODES:
                if old and (i == 2 or old["category"] == "science"):
                    c[i].execute("DELETE FROM articles WHERE aid=%s", (aid,))
                if i in dests:
                    insert(c, i, "articles", row)
            refresh_article(c, aid)
            return dict(record=row, nodes=dests)
        if table != "reads":
            raise ValueError("表名错误")
        rid = str(obj.get("id") or "r" + uuid.uuid4().hex)
        src, old = find(c, "reads", "id", rid)
        validate_mode(mode, old)
        row = merge(
            old,
            obj,
            "uid aid ts duration agreed commented shared detail",
            dict(
                id=rid,
                ts=ts,
                duration=1,
                agreed=False,
                commented=False,
                shared=False,
                detail="",
            ),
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
        return dict(record=row, nodes=[dest], periods=windows(row["ts"]))


def browse(c, q):
    table = q["table"]
    size, skip = min(100, max(1, num(q.get("size", 12)))), num(q.get("offset", 0))
    dests = [region_node(q["region"])] if q.get("region") else NODES
    args, cond = [], []
    category = q.get("category")

    def add(key, clause, convert=lambda x: x):
        if q.get(key) not in ("", None):
            cond.append(clause)
            args.append(convert(q[key]))

    if table == "users":
        base, order, key = "SELECT * FROM users", "uid", lambda r: r["uid"]
        add("uid", "uid=%s", num)
        add("name", "name ILIKE %s", lambda x: "%" + x + "%")
        add("dept", "dept=%s")
    elif table in ("articles", "be_read"):
        dests = [1] if category == "science" else [2]
        sel = "a.*" if table == "articles" else "b.*,a.title,a.category"
        base = f"SELECT {sel} FROM articles a"
        if table == "be_read":
            base += " JOIN be_read b USING(aid)"
        order, key = "a.aid", lambda r: r["aid"]
        add("aid", "a.aid=%s", num)
        add("category", "a.category=%s")
        add("title", "a.title ILIKE %s", lambda x: "%" + x + "%")
        if q.get("video"):
            cond.append("a.video<>''")
    elif table == "reads":
        base = """SELECT r.*,u.name,u.region,a.title,a.category FROM reads r
                  JOIN users u ON r.uid=u.uid LEFT JOIN articles a ON r.aid=a.aid"""
        order, key = 'r.ts DESC,r.id COLLATE "C"', lambda r: (-r["ts"], r["id"])
        add("id", "r.id=%s")
        add("uid", "r.uid=%s", num)
        add("aid", "r.aid=%s", num)
        add("since", "r.ts>=%s", int)
        add("until", "r.ts<%s", int)
        if category:
            # A semijoin allows filtering even if Beijing lacks the technology row.
            ids = [
                r["aid"]
                for r in c[2].execute(
                    "SELECT aid FROM articles WHERE category=%s", (category,)
                )
            ]
            cond.append("r.aid=ANY(%s)")
            args.append(ids)
    else:
        raise ValueError("表名错误")
    where = " WHERE " + " AND ".join(cond) if cond else ""
    data = []
    for i in dests:
        part = c[i].execute(
            f"{base}{where} ORDER BY {order} LIMIT %s", args + [skip + size + 1]
        )
        data.extend(dict(row, source=i) for row in part)
    page = sorted(data, key=key)[skip : skip + size + 1]
    rows = page[:size]
    missing = set()
    if table == "reads":
        missing = {r["aid"] for r in rows if r["title"] is None}
        if missing:
            remote = {
                r["aid"]: r
                for r in c[2].execute(
                    "SELECT aid,title,category FROM articles WHERE aid=ANY(%s)",
                    (list(missing),),
                )
            }
            for row in rows:
                if row["title"] is None:
                    row.update(remote[row["aid"]])
    return dict(rows=rows, more=len(page) > size, nodes=dests, remote=len(missing))


def details(c, ids):
    sql = """SELECT a.*,b.read_num,b.comment_num,b.agree_num,b.share_num
             FROM articles a JOIN be_read b USING(aid) WHERE a.aid=ANY(%s)"""
    return {r["aid"]: r for r in c[2].execute(sql, (ids,))}


def ranking(c, grain, day):
    if grain not in GRAINS:
        raise ValueError("无效时间粒度")
    period = windows(date.fromisoformat(day))[grain]
    row = (
        c[node(grain)]
        .execute(
            "SELECT * FROM popular_rank WHERE grain=%s AND period=%s", (grain, period)
        )
        .fetchone()
    )
    rows = []
    if row:
        full = details(c, row["article_aids"])
        rows = [dict(full[a], hits=h) for a, h in zip(row["article_aids"], row["hits"])]
    return dict(rows=rows, period=period, grain=grain, source=node(grain))


def article(c, aid):
    a = details(c, [aid]).get(aid)
    if not a:
        raise ValueError("文章不存在")
    path = DATA / "articles" / f"article{aid}"
    a["preview"] = bool(a["video"]) and (path / "preview.mp4").is_file()
    a["body"] = a["abstract"]
    if a["body_file"]:
        raw = (path / Path(a["body_file"]).name).read_bytes()
        try:
            a["body"] = raw.decode("utf8")
        except UnicodeDecodeError:
            a["body"] = raw.decode("cp1252", errors="replace")
    return a


def status(c):
    out = []
    for i in NODES:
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
                for t in TABLES
            }
            info["scores"] = (
                db.execute("SELECT count(*) AS n FROM scores").fetchone()["n"]
                if i == 1
                else 0
            )
            info.update(i=i, online=True, region=REGION[i])
            out.append(info)
        except psycopg.Error:
            out.append(dict(i=i, online=False, region=REGION[i]))
    return dict(nodes=out, pending=c.pending)
