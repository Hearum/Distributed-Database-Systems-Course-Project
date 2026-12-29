"""Independent audit against immutable generator output. Run on an unmodified load."""

import json
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone

from psycopg.rows import tuple_row

from dataset import DATA, records


def check(condition, hint):
    if not condition:
        raise AssertionError(hint)


def audit(c):
    users = {int(r["uid"]): r for r in records("user")}
    articles = {int(r["aid"]): r for r in records("article")}
    science = {k for k, v in articles.items() if v["category"] == "science"}
    media = Counter()
    for i in c.nodes:
        actual = {r["uid"]: r for r in c[i].execute("SELECT * FROM users")}
        expected = {k for k, v in users.items() if c.shards[v["region"].replace(" ", "")] == i}
        check(actual.keys() == expected, ("users", i))
        for u, r in actual.items():
            x = users[u]
            check(
                tuple(r.values())
                == (
                    u,
                    x["id"],
                    int(x["timestamp"]),
                    x["name"],
                    x["gender"],
                    x["email"],
                    x["phone"],
                    x["dept"],
                    x["grade"],
                    x["language"],
                    x["region"].replace(" ", ""),
                    x["role"],
                    x["preferTags"],
                    int(x["obtainedCredits"]),
                ),
                ("user", u),
            )
        actual = {r["aid"]: r for r in c[i].execute("SELECT * FROM articles")}
        check(
            actual.keys() == {aid for aid, x in articles.items() if i in c.replicas(x["category"])},
            ("articles", i),
        )
        for a, r in actual.items():
            x = articles[a]
            check(
                tuple(r.values())
                == (
                    a,
                    x["id"],
                    int(x["timestamp"]),
                    x["title"],
                    x["category"],
                    x["abstract"],
                    x["articleTags"],
                    x["authors"],
                    x["language"],
                    x["text"],
                    x["image"],
                    x["video"],
                ),
                ("article", a),
            )
            if i == c.replicas(x["category"])[0]:
                for k in ("text", "image", "video"):
                    for filename in filter(None, x[k].split(",")):
                        n = (DATA / "articles" / f"article{a}" / filename).stat().st_size
                        check(n > 0, filename)
                        media[k] += 1
                        media["bytes"] += n

    counters = defaultdict(Counter)
    lists = defaultdict(lambda: [[], [], [], []])
    last, ids, per_node = {}, set(), Counter()
    tz = timezone(timedelta(hours=8))
    with ExitStack() as batch:
        actual_reads = {}
        for i in c.nodes:
            batch.enter_context(c[i].transaction())
            cur = batch.enter_context(c[i].cursor("audit", row_factory=tuple_row))
            cur.itersize = 10000
            cur.execute(f"SELECT *,{i} FROM reads")
            for row in cur:
                check(row[0] not in actual_reads, ("duplicate database id", row[0]))
                actual_reads[row[0]] = row[1:]
        for x in records("read"):
            ts, uid, aid = int(x["timestamp"]), int(x["uid"]), int(x["aid"])
            shard = c.shards[users[uid]["region"].replace(" ", "")]
            flags = [x[k] == "1" for k in ("agreeOrNot", "commentOrNot", "shareOrNot")]
            check(x["id"] not in ids and aid in articles, x["id"])
            ids.add(x["id"])
            expected = (
                x["id"],
                ts,
                uid,
                aid,
                int(x["readTimeLength"]),
                *flags,
                x["commentDetail"],
                shard,
            )
            check(actual_reads.pop(x["id"], None) == expected[1:], ("event", x["id"]))
            per_node[shard] += 1
            last[aid] = max(last.get(aid, ts), ts)
            for j, ok in enumerate((True, flags[1], flags[0], flags[2])):
                if ok:
                    lists[aid][j].append(uid)
            day = datetime.fromtimestamp(ts // 1000, tz).date()
            monday = day - timedelta(days=day.isoweekday() - 1)
            for key in (
                ("daily", day),
                ("weekly", monday),
                ("monthly", day.replace(day=1)),
            ):
                counters[key][aid] += 1
        check(not actual_reads, "extra rows")
    by_grain = Counter()
    positions = 0
    for i in c.nodes:
        seen = set()
        for row in c[i].execute("SELECT * FROM be_read"):
            a = row["aid"]
            seen.add(a)
            expected = [a, f"b{a}", last.get(a, int(articles[a]["timestamp"]))]
            for uids in lists[a]:
                expected.extend((len(uids), sorted(uids)))
            check(list(row.values()) == expected, ("be_read", i, a))
        check(
            seen == {aid for aid, x in articles.items() if i in c.replicas(x["category"])},
            "Be-Read coverage",
        )
    check(
        c[c.scores].execute("SELECT count(*) AS n FROM scores").fetchone()["n"]
        == sum(map(len, counters.values())),
        "missing scores",
    )
    for i in c.nodes:
        for r in c[i].execute("SELECT * FROM scores"):
            check(
                c.scores == i and counters[r["grain"], r["period"]][r["aid"]] == r["hits"] > 0,
                ("scores", i),
            )
    for i in c.nodes:
        for r in c[i].execute("SELECT * FROM popular_rank"):
            g, p = r["grain"], r["period"]
            check(c.rank(g) == i, ("placement", g))
            counts = counters.pop((g, p))
            top = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))[:5]
            check(list(zip(r["article_aids"], r["hits"], strict=True)) == top, (g, p))
            by_grain[g] += 1
            positions += len(top)
    check(not counters, "missing rankings")
    return {
        "users": len(users),
        "articles": len(articles),
        "replicas": len(science),
        "read_ids": len(ids),
        "reads_per_node": per_node,
        "be_read_rows": len(articles) + len(science),
        "media": media,
        "windows": by_grain,
        "checked_positions": positions,
        "mismatches": 0,
    }


if __name__ == "__main__":
    from standby import coordinator

    with coordinator() as c:
        print(json.dumps(audit(c), indent=2))
