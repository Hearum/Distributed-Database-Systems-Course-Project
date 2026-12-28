"""Distributed load, derived tables and incremental maintenance."""

from collections import defaultdict
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from time import perf_counter

from cluster import NODES
from dataset import ROOT, records, require_inputs

REGION = {1: "Beijing", 2: "HongKong"}
GRAINS = ("daily", "weekly", "monthly")
TZ = timezone(timedelta(hours=8))
TABLES = ("users", "articles", "reads", "be_read", "popular_rank")
BE_GROUP = """SELECT aid, max(ts) AS last, array_agg(uid) AS readers,
    array_agg(uid) FILTER (WHERE commented) AS comments,
    array_agg(uid) FILTER (WHERE agreed) AS likes,
    array_agg(uid) FILTER (WHERE shared) AS shares FROM reads """
DAY_GROUP = """SELECT 'daily'::text AS grain, to_timestamp(ts/1000.0)::date AS period,
                      aid, count(*) AS hits FROM reads GROUP BY 2,3"""


def windows(d):
    if not isinstance(d, date):
        d = datetime.fromtimestamp(d / 1000, TZ).date()
    return {"daily": d, "weekly": d - timedelta(days=d.weekday()), "monthly": d.replace(day=1)}


def stamp(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=TZ).timestamp() * 1000)


def region_node(s):
    s = s.replace(" ", "")
    if s not in REGION.values():
        raise ValueError("地区应为 Beijing 或 HongKong")
    return 1 if s == "Beijing" else 2


def create_role(db, role):
    schema = (
        (ROOT / "schema.sql").read_text()
        if role != 3
        else "CREATE SCHEMA readlab; SET search_path TO readlab; "
    )
    schema += (ROOT / "ranking.sql").read_text()
    db.execute(
        schema.format(
            region=REGION.get(role, ""),
            categories="'science'" if role == 1 else "'science','technology'",
            grains={1: "'daily'", 2: "'weekly','monthly'", 3: "'daily','weekly','monthly'"}[role],
        )
    )
    if role != 2:
        db.execute("""CREATE TABLE scores (
            grain text NOT NULL, period date NOT NULL, aid integer NOT NULL, hits bigint NOT NULL,
            PRIMARY KEY(grain,period,aid))""")
    if role != 3:
        db.execute("CREATE TABLE media_config (root text PRIMARY KEY)")


def index_reads(db):
    db.execute("""CREATE INDEX reads_user ON reads (uid,ts DESC,id);
        CREATE INDEX reads_article ON reads (aid,ts DESC,id);
        CREATE INDEX reads_time ON reads (ts DESC,id) INCLUDE(aid);
        ANALYZE users; ANALYZE articles; ANALYZE reads""")


def create(c, replace=False):
    if c.nodes != NODES:
        raise ValueError("重新装载前请先收回排行节点")
    for i in NODES:
        if replace:
            for table in (
                "popular_rank",
                "be_read",
                "reads",
                "articles",
                "users",
                "scores",
                "media_config",
            ):
                c[i].execute(f"DROP TABLE IF EXISTS readlab.{table}")
        create_role(c[i], i)


def load(c, media_root, replace=False):
    require_inputs()
    t0 = perf_counter()
    report = {}

    def mark(name):
        nonlocal t
        report[name] = round(perf_counter() - t, 4)
        t = perf_counter()
        print(name, report[name], "s", flush=True)

    t = t0
    with c.transaction():
        create(c, replace)
        for i in NODES:
            c[i].execute("INSERT INTO media_config VALUES (%s)", (media_root,))
        mark("schema")
        routes, articles = {}, {}
        seen_ids = set()
        for name in ("user", "article", "read"):
            with ExitStack() as batch:
                out = {
                    i: batch.enter_context(c[i].cursor().copy(f"COPY {name}s FROM STDIN"))
                    for i in NODES
                }
                for x in records(name):
                    if name == "user":
                        uid = int(x["uid"])
                        if uid in routes:
                            raise ValueError(f"duplicate uid: {uid}")
                        n = routes[uid] = region_node(x["region"])
                        out[n].write_row(
                            (
                                x["uid"],
                                x["id"],
                                x["timestamp"],
                                x["name"],
                                x["gender"],
                                x["email"],
                                x["phone"],
                                x["dept"],
                                x["grade"],
                                x["language"],
                                REGION[n],
                                x["role"],
                                x["preferTags"],
                                x["obtainedCredits"],
                            )
                        )
                    elif name == "article":
                        row = (
                            x["aid"],
                            x["id"],
                            x["timestamp"],
                            x["title"],
                            x["category"],
                            x["abstract"],
                            x["articleTags"],
                            x["authors"],
                            x["language"],
                            x["text"],
                            x["image"],
                            x["video"],
                        )
                        articles[int(x["aid"])] = x["category"]
                        out[2].write_row(row)
                        if x["category"] == "science":
                            out[1].write_row(row)
                    else:
                        if x["id"] in seen_ids:
                            raise ValueError("duplicate read ID: " + x["id"])
                        seen_ids.add(x["id"])
                        if int(x["aid"]) not in articles:
                            raise ValueError("unknown aid: " + x["aid"])
                        out[routes[int(x["uid"])]].write_row(
                            (
                                x["id"],
                                x["timestamp"],
                                x["uid"],
                                x["aid"],
                                x["readTimeLength"],
                                x["agreeOrNot"],
                                x["commentOrNot"],
                                x["shareOrNot"],
                                x["commentDetail"],
                            )
                        )
            mark(name)
        for i in NODES:
            index_reads(c[i])
        mark("indexes")
        rebuild(c, mark)
    mark("commit")
    report["total"] = round(perf_counter() - t0, 4)
    return report


def be_rows(c, aid=None):
    groups = defaultdict(list)
    for i in NODES:
        clause = "" if aid is None else "WHERE aid=%s "
        params = () if aid is None else (aid,)
        for p in c[i].execute(BE_GROUP + clause + "GROUP BY aid", params):
            groups[p["aid"]].append(p)
    q = "SELECT aid,category,ts FROM articles"
    for a in c[2].execute(q if aid is None else q + " WHERE aid=%s", params):
        parts = groups[a["aid"]]
        data = [
            a["aid"],
            "b" + str(a["aid"]),
            max((p["last"] for p in parts), default=a["ts"]),
        ]
        for field in ("readers", "comments", "likes", "shares"):
            ids = sorted(u for p in parts for u in (p[field] or []))
            data.extend((len(ids), ids))
        yield a["category"], data


def rank_row(grain, period, aids, hits):
    return (f"{grain}-{period}", stamp(period), grain, period, aids, hits)


def rebuild(c, mark=lambda _: None):
    for i in NODES:
        c[i].execute("TRUNCATE be_read, popular_rank")
    rows = list(be_rows(c))
    with ExitStack() as stack:
        out = {i: stack.enter_context(c[i].cursor().copy("COPY be_read FROM STDIN")) for i in NODES}
        for category, data in rows:
            out[2].write_row(data)
            if category == "science":
                out[1].write_row(data)
    mark("be_read")
    if c.scores == 3:
        c[3].execute("TRUNCATE popular_rank")
    s = c[c.scores]
    s.execute("TRUNCATE scores")
    s.execute("DROP INDEX IF EXISTS best")

    def transfer(db, table):
        with (
            db.cursor().copy(f"COPY ({DAY_GROUP}) TO STDOUT (FORMAT BINARY)") as src,
            s.cursor().copy(f"COPY {table} FROM STDIN (FORMAT BINARY)") as dst,
        ):
            buf = bytearray()
            for block in src:
                buf.extend(block)
                if len(buf) > 1024 * 1024:
                    dst.write(bytes(buf))
                    buf.clear()
            if buf:
                dst.write(bytes(buf))

    transfer(c[2], "scores")
    incoming = DAY_GROUP
    if c.scores == 3:
        # Temporary tables cannot participate in PREPARE TRANSACTION.
        s.execute("CREATE TABLE incoming (LIKE scores)")
        transfer(c[1], "incoming")
        incoming = "SELECT * FROM incoming"
    s.execute(f"""INSERT INTO scores {incoming}
        ON CONFLICT(grain,period,aid) DO UPDATE SET hits=scores.hits+excluded.hits""")
    if c.scores == 3:
        s.execute("DROP TABLE incoming")
    for unit in ("week", "month"):
        s.execute(f"""INSERT INTO scores SELECT '{unit}ly',date_trunc('{unit}',period)::date,
            aid,sum(hits) FROM scores WHERE grain='daily' GROUP BY 2,3""")
    s.execute("CREATE INDEX best ON scores(grain,period,hits DESC,aid)")
    s.execute("ANALYZE scores")
    ranks = s.execute("""SELECT grain,period,array_agg(aid ORDER BY hits DESC,aid) AS aids,
        array_agg(hits ORDER BY hits DESC,aid) AS counts FROM
        (SELECT *,row_number() OVER(PARTITION BY grain,period ORDER BY hits DESC,aid) AS pos
         FROM scores) r WHERE pos<=5 GROUP BY grain,period""").fetchall()
    for r in ranks:
        c[c.rank(r["grain"])].execute(
            "INSERT INTO popular_rank VALUES (%s,%s,%s,%s,%s,%s)",
            rank_row(r["grain"], r["period"], r["aids"], r["counts"]),
        )
    mark("popular_rank")


def refresh_article(c, aid):
    for category, data in be_rows(c, aid):
        for i in NODES if category == "science" else [2]:
            c[i].execute("DELETE FROM be_read WHERE aid=%s", (aid,))
            c[i].execute("INSERT INTO be_read VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", data)


def adjust(c, before, after):
    """Only touch changed windows. Avoid transient empty or stale ranks on corrections."""
    changes = defaultdict(int)
    for event, delta in ((before, -1), (after, 1)):
        if event:
            for g, d in windows(event["ts"]).items():
                changes[g, d, event["aid"]] += delta
    touched = set()
    for (g, d, aid), delta in changes.items():
        if not delta:
            continue
        touched.add((g, d))
        r = (
            c[c.scores]
            .execute(
                """INSERT INTO scores VALUES (%s,%s,%s,%s)
            ON CONFLICT(grain,period,aid) DO UPDATE SET hits=scores.hits+excluded.hits
            RETURNING hits""",
                (g, d, aid, delta),
            )
            .fetchone()
        )
        if r["hits"] < 0:
            raise RuntimeError("negative score")
        if not r["hits"]:
            c[c.scores].execute(
                "DELETE FROM scores WHERE grain=%s AND period=%s AND aid=%s",
                (g, d, aid),
            )
    for g, d in touched:
        rows = (
            c[c.scores]
            .execute(
                """SELECT aid,hits FROM scores WHERE grain=%s AND period=%s
            ORDER BY hits DESC,aid LIMIT 5""",
                (g, d),
            )
            .fetchall()
        )
        c[c.rank(g)].execute("DELETE FROM popular_rank WHERE grain=%s AND period=%s", (g, d))
        if rows:
            c[c.rank(g)].execute(
                "INSERT INTO popular_rank VALUES (%s,%s,%s,%s,%s,%s)",
                rank_row(g, d, [x["aid"] for x in rows], [x["hits"] for x in rows]),
            )
    for aid in {e["aid"] for e in (before, after) if e}:
        refresh_article(c, aid)
