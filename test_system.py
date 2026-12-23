"""Integration test. Run only on a fresh, disposable copy of the course dataset."""

import os
import subprocess
import sys
import json
from datetime import date
from cluster import Cluster, NODES, exclusive
from service import mutate, browse, ranking, find, by_aid
from engine import rebuild, stamp
from benchmark import timed, summary, direct

U, A = 900001, 900002
INIT = dict(table="users", mode="insert", uid=U, region="Beijing", name="test-user")
CHANGE = dict(table="users", mode="update", uid=U, region="HongKong")
DAY = "2018-01-11"
TS = stamp(date.fromisoformat(DAY))


def crash(stage):
    db = Cluster()
    db.recover()

    def kill(at):
        if at == stage:
            os._exit(44)

    db.fault = kill
    mutate(db, CHANGE)


def exercise(c):
    if find(c, "users", "uid", U)[1] or by_aid(c, A):
        raise RuntimeError("Use a fresh test copy")
    stats = {}

    def sample(name, rows):
        stats[name] = summary([timed(lambda: mutate(c, row))[1] for row in rows])

    sample("insert_users", [dict(INIT, uid=U + i) for i in range(31)])
    sample(
        "update_users",
        [dict(INIT, mode="update", obtained_credits=i) for i in range(31)],
    )
    ins = dict(
        table="articles", mode="insert", aid=A, title="Test article", category="science"
    )
    sample("insert_articles", [dict(ins, aid=A + i) for i in range(31)])
    sample(
        "update_articles",
        [dict(ins, mode="update", title="version" + str(i)) for i in range(31)],
    )
    read = dict(
        table="reads", mode="insert", uid=U, aid=A, ts=TS, agreed=True, shared=True
    )
    sample("insert_reads", [dict(read, id=f"test{i}") for i in range(31)])
    sample(
        "update_reads",
        [dict(read, mode="update", id=f"test{i}", commented=True) for i in range(31)],
    )
    for n in NODES:
        r = c[n].execute("SELECT * FROM be_read WHERE aid=%s", (A,)).fetchone()
        assert (
            r["read_uids"]
            == r["agree_uids"]
            == r["share_uids"]
            == r["comment_uids"]
            == [U] * 31
        )
    assert ranking(c, "daily", DAY)["rows"][0]["hits"] == 31
    for invalid in (
        INIT,
        dict(read, id="test0"),
        dict(read, aid=1900000),
        dict(read, uid=1900000),
    ):
        try:
            mutate(c, invalid)
            raise AssertionError("invalid request accepted")
        except ValueError:
            c.recover()
    # Force an actual abrupt coordinator exit after each of the two critical protocol steps.
    c.close()
    for stage, target in [("prepared", 1), ("one_committed", 2)]:
        proc = subprocess.run([sys.executable, __file__, "--child", stage])
        assert proc.returncode == 44
        c.recover()
        for i in NODES:
            assert bool(
                c[i].execute("SELECT uid FROM users WHERE uid=%s", (U,)).fetchone()
            ) == (i == target)
            assert c[i].execute(
                "SELECT count(*) AS n FROM reads WHERE uid=%s", (U,)
            ).fetchone()["n"] == (31 if i == target else 0)
            assert (
                c[i]
                .execute("SELECT count(*) AS n FROM pg_prepared_xacts")
                .fetchone()["n"]
                == 0
            )
        stats[stage] = dict(owner=target, events=31, prepared=0)
    move = mutate(c, dict(CHANGE, region="Beijing"))
    assert move["moved"] == 31
    mutate(c, dict(ins, mode="update", category="technology"))
    for t in ("articles", "be_read"):
        assert not c[1].execute(f"SELECT * FROM {t} WHERE aid=%s", (A,)).fetchone()
    page = browse(
        c, dict(table="reads", region="Beijing", uid=U, category="technology")
    )
    assert (
        page["remote"] == 1
        and page["more"]
        and all(r["title"] == "Test article" for r in page["rows"])
    )
    mutate(c, dict(ins, mode="update"))
    corrected = dict(
        read, mode="update", id="test0", uid=0, aid=247, ts=stamp(date(2020, 2, 29))
    )
    mutate(c, corrected)
    assert find(c, "reads", "id", "test0")[0] == 2
    assert ranking(c, "daily", DAY)["rows"][0]["hits"] == 30
    for g in ("daily", "weekly", "monthly"):
        x = ranking(c, g, "2020-02-29")["rows"]
        assert len(x) == 1 and x[0]["aid"] == 247
        assert ranking(c, g, DAY)["rows"] == direct(c, g, DAY)
    mutate(c, dict(read, mode="update", id="test0"))
    assert all(
        not ranking(c, g, "2020-02-29")["rows"] for g in ("daily", "weekly", "monthly")
    )

    # Compare incremental maintenance to a complete rebuild, for every period and article.
    def state():
        return [
            [
                list(c[i].execute(f"SELECT * FROM {t} ORDER BY id"))
                for t in ("popular_rank", "be_read")
            ]
            for i in NODES
        ]

    before = state()
    with c.transaction():
        rebuild(c)
    assert state() == before
    stats["incremental_matches_rebuild"] = True
    return stats


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        crash(sys.argv[2])
    elif sys.argv[1:] == ["--test-copy"] and os.getenv("READLAB_HOME"):
        with exclusive():
            c = Cluster()
            c.recover()
            print(json.dumps(exercise(c), indent=2))
    else:
        sys.exit(
            "Use --test-copy with READLAB_HOME pointing to a disposable restored snapshot."
        )
