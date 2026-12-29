"""Integration checks on an explicitly selected disposable pair of databases."""

import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Event
from uuid import uuid4

from benchmark import direct
from cluster import DATABASE, GRAINS, NODES, Cluster
from engine import TZ, stamp
from planner_stats import REFRESH_AFTER
from runtime import Config, Runtime
from service import find, mutate, ranking
from standby import coordinator


def available(c, table, field):
    used = {row[field] for i in NODES for row in c[i].execute(f"SELECT {field} FROM {table}")}
    candidate = 0
    while True:
        if candidate not in used:
            yield candidate
        candidate += 1


def crash(stage, change):
    db = Cluster()
    db.recover()

    def kill(at):
        if at == stage:
            os._exit(44)

    db.fault = kill
    mutate(db, change)


def exercise(c):
    uids, aids = available(c, "users", "uid"), available(c, "articles", "aid")
    u, other = next(uids), next(uids)
    a, b = next(aids), next(aids)
    rid = "case-" + uuid4().hex
    day = c[1].execute("SELECT max(period) d FROM popular_rank").fetchone()["d"]
    day = day or datetime.now(TZ).date()
    second = day - timedelta(days=1)
    rt = Runtime(c, Config(strategy="cbo", redis=True, intra=True, inter=True, readers=3))
    initial = rt.catalog
    assert initial is not None

    def save(**data):
        return rt.execute("save", data)

    def page():
        return rt.execute("browse", {"table": "reads", "uid": u})["rows"]

    def change(region):
        return {"table": "users", "mode": "update", "uid": u, "region": region}

    def ranks_match():
        for g in GRAINS:
            for d in (day, second):
                assert ranking(c, g, str(d))["rows"] == direct(c, g, str(d))

    def state():
        return [
            [
                list(c[i].execute(f"SELECT * FROM {t} ORDER BY id"))
                for t in ("popular_rank", "be_read")
            ]
            for i in NODES
        ]

    try:
        for uid, region in ((u, "Beijing"), (other, "HongKong")):
            save(table="users", mode="insert", uid=uid, region=region)
        for aid, category in ((a, "science"), (b, "technology")):
            save(
                table="articles",
                mode="insert",
                aid=aid,
                title=f"case {aid}",
                category=category,
            )
        read = {
            "table": "reads",
            "id": rid,
            "uid": u,
            "aid": a,
            "ts": stamp(day),
            "agreed": True,
        }
        assert rt.catalog is initial
        rt.stats_changes = REFRESH_AFTER - 1
        save(**read, mode="insert")
        assert (
            rt.stats_changes == 0
            and rt.catalog.regions["Beijing"].reads == initial.regions["Beijing"].reads + 1
        )
        assert rt.catalog.articles["all"].rows == initial.articles["all"].rows + 2
        save(**read, mode="update", commented=True)
        ranks_match()
        for i in NODES:
            row = c[i].execute("SELECT * FROM be_read WHERE aid=%s", (a,)).fetchone()
            assert row["read_uids"] == row["comment_uids"] == row["agree_uids"] == [u]
        for value in (False, 1.9, "1.9", -1):
            for field in ("uid", "aid"):
                try:
                    save(**dict(read, mode="update", **{field: value}))
                except ValueError:
                    pass
                else:
                    raise AssertionError("invalid ID accepted")
        assert page()[0]["aid"] == a
        # Reproduce an abrupt process exit with both transactions prepared and
        # after one commit. The owner of the outer lock waits for the child.
        for stage, target in (("prepared", 1), ("one_committed", 2)):
            c.close()
            proc = subprocess.run(
                [
                    sys.executable,
                    __file__,
                    "--child",
                    stage,
                    json.dumps(change("HongKong")),
                ],
                check=False,
            )
            assert proc.returncode == 44
            c.pending = True
            assert [r["source"] for r in page()] == [target]
            assert find(c, "users", "uid", u)[0] == target
            assert rt.catalog.regions["Beijing"].reads == initial.regions["Beijing"].reads + int(
                target == 1
            )
            assert rt.catalog.regions["HongKong"].reads == initial.regions["HongKong"].reads + int(
                target == 2
            )
            assert all(
                not c[i]
                .execute("SELECT gid FROM pg_prepared_xacts WHERE database=current_database()")
                .fetchall()
                for i in NODES
            )
        assert save(**change("Beijing"))["moved"] == 1

        def reader():
            while not done.is_set():
                rows = page()
                assert len(rows) == 1 and rows[0]["id"] == rid
                assert (rows[0]["source"], rows[0]["region"]) in (
                    (1, "Beijing"),
                    (2, "HongKong"),
                )
                assert rows[0]["category"] in ("science", "technology")
                ready.set()

        done, ready = Event(), Event()
        with ThreadPoolExecutor(4) as pool:
            readers = [pool.submit(reader) for _ in range(3)]
            try:
                assert ready.wait(10)
                for region in ("HongKong", "Beijing"):
                    assert pool.submit(save, **change(region)).result(timeout=15)["moved"] == 1
                    assert page()[0]["region"] == region
                for category in ("technology", "science"):
                    save(table="articles", mode="update", aid=a, category=category)
                    for table in ("articles", "be_read"):
                        exists = (
                            c[1].execute(f"SELECT 1 FROM {table} WHERE aid=%s", (a,)).fetchone()
                        )
                        assert bool(exists) == (category == "science")
                    assert page()[0]["category"] == category
                save(**read, mode="update", shared=True)
                assert page()[0]["shared"]
            finally:
                done.set()
            for future in readers:
                future.result()
        save(**dict(read, mode="update", uid=other, aid=b, ts=stamp(second)))
        assert not page() and find(c, "reads", "id", rid)[0] == 2
        ranks_match()
        before = state()
        rt.execute("rebuild", {})
        assert state() == before
        assert (
            rt.stats_changes == 0
            and rt.catalog.regions["Beijing"].reads == initial.regions["Beijing"].reads
        )
        return {
            "migration": True,
            "catalog_refresh": True,
            "replicas": True,
            "concurrent_reads": True,
            "prepared": True,
            "one_committed": True,
            "incremental_matches_rebuild": True,
        }
    finally:
        rt.close()


if __name__ == "__main__":
    if os.getenv("READLAB_TEST"):
        from demo_cluster import verify_project

        verify_project()
    elif DATABASE == "readlab" and not os.getenv("READLAB_DSN1"):
        sys.exit("Select a disposable database with READLAB_DB")
    if len(sys.argv) == 4 and sys.argv[1] == "--child":
        crash(sys.argv[2], json.loads(sys.argv[3]))
    elif sys.argv[1:] == ["--test-copy"] and os.getenv("READLAB_HOME"):
        with coordinator() as db:
            print(json.dumps(exercise(db), indent=2))
    else:
        sys.exit("Use --test-copy and READLAB_HOME for an isolated pair.")
