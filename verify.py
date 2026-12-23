"""Independent audit against immutable generator output. Run on an unmodified load."""

from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from heapq import merge
from operator import itemgetter
import json
from psycopg.rows import tuple_row
from cluster import NODES
from dataset import DATA
from engine import records


def check(condition, hint):
    if not condition:
        raise AssertionError(hint)


def audit(c):
    users = {int(r["uid"]): r for r in records("user")}
    articles = {int(r["aid"]): r for r in records("article")}
    science = {k for k, v in articles.items() if v["category"] == "science"}
    media = Counter()
    for i in NODES:
        actual = {r["uid"]: r for r in c[i].execute("SELECT * FROM users")}
        expected = {
            k for k, v in users.items() if (v["region"] == "Beijing") == (i == 1)
        }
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
            actual.keys() == (science if i == 1 else articles.keys()), ("articles", i)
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
            if i == 2:
                for k in ("text", "image", "video"):
                    for filename in filter(None, x[k].split(",")):
                        n = (
                            (DATA / "articles" / f"article{a}" / filename)
                            .stat()
                            .st_size
                        )
                        check(n > 0, filename)
                        media[k] += 1
                        media["bytes"] += n

    counters = defaultdict(Counter)
    lists = defaultdict(lambda: [[], [], [], []])
    last, ids, per_node = {}, set(), Counter()
    tz = timezone(timedelta(hours=8))
    with ExitStack() as batch:
        cursors = []
        for i in NODES:
            batch.enter_context(c[i].transaction())
            cur = batch.enter_context(c[i].cursor("audit", row_factory=tuple_row))
            cur.itersize = 10000
            cur.execute(f"SELECT *,{i} FROM reads ORDER BY ts,id")
            cursors.append(cur)
        rows = merge(*cursors, key=itemgetter(1, 0))
        for x in records("read"):
            ts, uid, aid = int(x["timestamp"]), int(x["uid"]), int(x["aid"])
            shard = 1 if users[uid]["region"] == "Beijing" else 2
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
            check(next(rows, None) == expected, ("event", x["id"]))
            per_node[shard] += 1
            last[aid] = ts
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
        check(next(rows, None) is None, "extra rows")
    by_grain = Counter()
    positions = 0
    for i in NODES:
        seen = set()
        for row in c[i].execute("SELECT * FROM be_read"):
            a = row["aid"]
            seen.add(a)
            expected = [a, f"b{a}", last.get(a, int(articles[a]["timestamp"]))]
            for uids in lists[a]:
                expected.extend((len(uids), sorted(uids)))
            check(list(row.values()) == expected, ("be_read", i, a))
        check(seen == (science if i == 1 else articles.keys()), "Be-Read coverage")
        for r in c[i].execute("SELECT * FROM popular_rank"):
            g, p = r["grain"], r["period"]
            check((g == "daily") == (i == 1), ("placement", g))
            counts = counters.pop((g, p))
            top = sorted(counts.items(), key=lambda pair: (-pair[1], pair[0]))[:5]
            check(list(zip(r["article_aids"], r["hits"])) == top, (g, p))
            by_grain[g] += 1
            positions += len(top)
    check(not counters, "missing rankings")
    return dict(
        users=len(users),
        articles=len(articles),
        replicas=len(science),
        read_ids=len(ids),
        reads_per_node=per_node,
        be_read_rows=len(articles) + len(science),
        media=media,
        windows=by_grain,
        checked_positions=positions,
        mismatches=0,
    )


if __name__ == "__main__":
    from cluster import Cluster, exclusive

    with exclusive():
        c = Cluster()
        c.recover()
        print(json.dumps(audit(c), indent=2))
