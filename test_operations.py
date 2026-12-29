"""Destructive regression suite. Run via demo_cluster.py --check in a fresh project only."""

import json
import os
from threading import Event, Thread
from time import monotonic, sleep
from unittest.mock import patch

import docker_admin as docker
import media
import standby
from cluster import Cluster, compose, exclusive, initial, persist, read_state
from dataset import HOME
from demo_cluster import verify_project
from engine import load
from placement import manage
from runtime import Config, Runtime
from sample import sample
from test_queries import check, data
from test_system import exercise
from verify import audit


def wait_for(fn):
    end = monotonic() + 40
    while not fn():
        if monotonic() > end:
            raise AssertionError("超时，检查复制与监视状态")
        sleep(0.2)


def stop_node(i):
    verify_project()
    docker.require(i)
    compose("stop", f"pg{i}")


def reject(fn):
    try:
        fn()
    except (ValueError, RuntimeError):
        return
    raise AssertionError("invalid action accepted")


def inject(db, stage, action):
    class Interrupted(Exception):
        pass

    def interrupt(when):
        if stage == when:
            raise Interrupted()

    db.fault = interrupt
    try:
        action()
        raise AssertionError(f"missing fault {stage}")
    except Interrupted:
        assert db.pending
    finally:
        db.fault = None
        db.close()


def pages(rt):
    return [
        data(
            rt.execute(
                "browse",
                {
                    "table": table,
                    "category": cat,
                    "region": region,
                    "size": 5,
                    "offset": offset,
                },
            )
        )
        for table in ("users", "articles", "be_read", "reads")
        for cat in ([""] if table == "users" else ["", "science", "technology"])
        for region in (["", "Beijing", "HongKong"] if table == "reads" else [""])
        for offset in (0, 5, 120)
    ]


def layouts(c):
    rt = Runtime(c, Config(intra=True, strategy="cbo", redis=True))
    try:
        original = pages(rt)
        before = c.shards.copy()
        for i in (3, 4):
            if i not in c.registered:
                rt.manage("join", target=i)
        assert c.shards == before
        reject(lambda: rt.manage("join", target=3))
        reject(lambda: rt.manage("drop", 1))
        reject(lambda: rt.manage("migrate", 2, 1, units=["science2"]))
        reject(lambda: rt.manage("migrate", 2, 3, units=["technology"], version=-1))
        reject(lambda: rt.manage("migrate", 2, 5, units=["technology"]))
        for src, dst, units in [
            (2, 3, ["technology", "weekly", "monthly"]),
            (1, 3, ["scores", "daily"]),
            (2, 1, ["HongKong"]),
            (1, 4, ["Beijing", "HongKong"]),
            (2, 3, ["science2"]),
            (3, 2, ["science2"]),
            (4, 1, ["Beijing"]),
            (4, 2, ["HongKong"]),
            (3, 1, ["scores", "daily"]),
            (3, 2, ["technology", "weekly", "monthly"]),
        ]:
            result = rt.manage("migrate", src, dst, units=units)
            assert result["cross_dc"] == (c.site(src) != c.site(dst)) and result["copies"]
            # Check the migrated tables before rebuild can repair missing derived rows.
            audit(c)
            assert pages(rt) == original
            if (src, dst) in ((2, 3), (1, 4)) and ("technology" in units or "Beijing" in units):
                check(c)
            if len(c.read_nodes) == 1:
                result = rt.execute("browse", {"table": "reads"})
                assert len(result["nodes"]) == 1
                assert sum(v.reads for v in rt.catalog.regions.values()) == 120
                assert (
                    sum(x["tag"] == "scan" for x in rt.metrics.snapshot()["recent"][0]["calls"])
                    == 1
                )
            for strategy in ("baseline", "rbo"):
                other = Runtime(c, Config(strategy=strategy, intra=True))
                try:
                    assert pages(other) == original
                finally:
                    other.close()
            rt.execute("rebuild", {})
            audit(c)
        assert c.shards == before
        for phase in ("prepared", "decided", "one_committed", "committed", "published"):
            inject(c, phase, lambda: manage(c, "migrate", 2, 3, units=["technology"]))
            rt.recover()
            assert c.shards["technology"] == (2 if phase == "prepared" else 3)
            audit(c)
            if c.shards["technology"] == 3:
                rt.manage("migrate", 3, 2, units=["technology"])
        assert c.shards == before
        with patch("placement.copy_table", side_effect=RuntimeError("bad checksum")):
            reject(lambda: rt.manage("migrate", 2, 3, units=["technology"]))
        rt.recover()
        assert c.shards == before
        audit(c)
        rt.manage("drop", 3)
        rt.manage("drop", 4)
    finally:
        rt.close()
    print("多布局查询、同节点合并、重建和迁移中断通过", flush=True)


def network(c):
    for site in ("DC1", "DC2"):
        rt = Runtime(
            c,
            Config(
                strategy="cbo",
                coordinator_dc=site,
                local_rtt_ms=0,
                remote_rtt_ms=2,
                remote_bandwidth=1000000,
                simulate=True,
            ),
        )
        try:
            rt.execute("browse", {"table": "reads", "category": "technology"})
            event = rt.metrics.snapshot()["recent"][0]
            assert {call["link"] for call in event["calls"]} == {"local", "remote"}
            for call in event["calls"]:
                assert (call["rtt_ms"] == 0) == (site == c.site(call["node"]))
                assert (
                    abs(
                        call["delay_ms"]
                        - 1000 * rt.config.delay(call["sent"] + call["received"], call["dc"])
                    )
                    < 0.001
                )
        finally:
            rt.close()


def failover(c):
    rt = Runtime(c, Config(strategy="cbo", redis=True))
    stop = Event()
    thread = Thread(target=rt.watch, args=(stop,))
    thread.start()
    try:
        stop_node(5)
        rt.execute("save", {"table": "users", "mode": "update", "uid": 7, "name": "confirmed"})
        assert not standby.pairs()["1"]["eligible"] and standby.pairs()["2"]["eligible"]
        reject(lambda: rt.manage("promote", 1))
        compose("start", "pg5")
        wait_for(lambda: standby.pairs()["1"]["eligible"])
        stop_node(1)
        wait_for(lambda: c.shards["Beijing"] == 5 and not c.pending)
        assert rt.execute("browse", {"table": "users", "uid": 7})["rows"][0]["name"] == "confirmed"
        check(c)
        rt.execute("save", {"table": "users", "mode": "update", "uid": 7, "name": "user7"})
        audit(c)
        rt.manage("arm", 5, 1, reseed=True)
        assert c.shards["Beijing"] == 5
        assert not docker.guard(1).exists()
        rt.manage("switchover", 5)
        assert c.shards["Beijing"] == 1 and standby.pairs()["1"]["eligible"]
        audit(c)
    finally:
        stop.set()
        thread.join()
        rt.close()
    print("降级、追赶、接管和手动切回通过", flush=True)


def empty_failover(c):
    manage(c, "join", target=3, standby=4)
    reject(lambda: manage(c, "arm", 4, 3))
    manage(c, "drop", 3, with_standby=True)
    assert 3 not in c.registered and 4 not in c.registered
    manage(c, "reset-empty", 4)
    manage(c, "join", target=3)
    manage(c, "arm", 3, 4)
    for phase in ("before", "prepared", "one_committed"):
        if phase != "before":
            inject(c, phase, lambda: manage(c, "migrate", 2, 3, units=["technology"]))
        stop_node(3)
        standby.preflight(c)
        c.recover()
        assert c.shards["technology"] == (4 if phase == "one_committed" else 2)
        assert not c[4].execute("SELECT 1 FROM pg_prepared_xacts").fetchone()
        audit(c)
        if phase != "one_committed":
            manage(c, "arm", 4, 3, reseed=True)
            manage(c, "switchover", 4)
    manage(c, "migrate", 4, 2, units=["technology"])
    manage(c, "drop", 3)
    manage(c, "drop", 4)
    print("空主库及首次迁入接管通过", flush=True)


def media_checks(c, root):
    from maintenance import snapshot
    from service import article

    verify_project()
    # Reproduce the two pre-upgrade configuration copies in disposable databases.
    for i in c.nodes:
        c[i].execute("CREATE TABLE media_config(root text PRIMARY KEY)")
        c[i].execute("INSERT INTO media_config VALUES (%s)", (root if i == 1 else "/conflict",))
    persist(HOME / "routes", [1, 2])
    reject(c.recover)
    c[2].execute("UPDATE media_config SET root=%s", (root,))
    c.recover()
    assert c.state["media"] == root
    audit(c)
    candidate = media.upload()["root"]
    assert c.state["media"] == root
    for stage in ("prepared", "committed"):
        inject(c, stage, lambda: load(c, candidate, replace=True))
        c.recover()
        assert c.state["media"] == (root if stage == "prepared" else candidate)
    snapshot(c, HOME / "snapshot")
    manage(c, "join", target=3)
    manage(c, "move", 2, 3)
    manage(c, "drop", 2)
    c.close()
    c.recover()
    assert "same text" in article(c, 3)["body"]
    media.verify(c.state["media"])
    manage(c, "join", target=2)
    manage(c, "move", 3, 2)
    manage(c, "drop", 3)
    audit(c)
    # Use a fresh pair for restore. Keep the first pair, all its volumes and media intact.
    for i in (3, 4):
        manage(c, "join", target=i)
    original = c.next_state()
    after = c.next_state()
    after.update(shards=initial((3, 4)), media=None)
    c.publish(after)
    # PG3 just hosted a fragment and still has empty application tables.
    # Restore to a new volume so pg_restore cannot overlay previous data.
    docker.fence(3, "隔离测试快照目标", stop=True)
    docker.seed(3, 3, reset=True)
    c.close()
    from placement import inspect

    after = c.next_state()
    after["systems"]["3"] = inspect(c[3])["sysid"]
    c.publish(after)
    snapshot(c, HOME / "snapshot", True)
    assert c.state["media"] == candidate
    audit(c)
    original["version"] = c.state["version"] + 1
    for slot in ("3", "4"):
        original["sites"].pop(slot)
        original["systems"].pop(slot)
    c.publish(original)
    c.close()
    for i in (3, 4):
        docker.fence(i, "重建隔离测试空节点", stop=True)
        docker.seed(i, i, reset=True)
    c.recover()
    print("媒体升级、装载中断、原 PG2 下线与快照恢复通过", flush=True)
    return candidate


def compact_checks(c):
    """Four PG containers. Never start a second pair or the media services."""
    verify_project()
    standby.bind(c, 1, 5, initial=True)
    docker.up("pg3")
    manage(c, "join", target=3)
    stop_node(3)
    standby.preflight(c)
    c.recover()
    check(c)
    docker.up("pg3")
    manage(c, "migrate", 2, 3, units=["technology"])
    assert 3 in c.nodes
    check(c)
    audit(c)
    stop_node(3)
    c.close()
    rt = Runtime(Cluster(), Config(strategy="cbo", redis=True), defer=True)
    try:
        rt.recover()
        assert rt.writer.unavailable == {3}
        assert rt.execute("browse", {"table": "users", "region": "Beijing"})["rows"]
        assert rt.execute("browse", {"table": "articles", "category": "science"})["rows"]
        reject(lambda: rt.execute("browse", {"table": "articles"}))
        reject(lambda: rt.execute("rebuild", {}))
        docker.up("pg3")
        assert rt._health_changed()
        with rt.gate.acquire(True):
            rt._recover_locked()
        assert not rt.writer.unavailable
        rt.manage("migrate", 3, 2, units=["technology"])
        # Replica unavailable, then a transient replay error during rejoin.
        stop_node(5)
        rt.execute("save", {"table": "users", "mode": "update", "uid": 7, "name": "user7"})
        assert not standby.pairs()["1"]["eligible"]
        docker.up("pg5")
        wait_for(lambda: standby.pairs()["1"]["state"] == "catching")
        with patch("standby.wait_replay", side_effect=RuntimeError("injected replay timeout")):
            standby.check_pair(1, restore=True)
        assert standby.pairs()["1"]["state"] == "degraded"
        assert not standby.check_primary(1, standby.pairs()["1"])["target"]
        rt.execute("save", {"table": "users", "mode": "update", "uid": 7, "name": "user7"})
        wait_for(lambda: standby.pairs()["1"]["state"] == "catching")
        standby.check_pair(1, restore=True)
        assert standby.pairs()["1"]["eligible"]
        before = rt.writer.state["version"]
        stop_node(1)
        with rt.gate.acquire(True):
            rt._recover_locked()
        assert rt.writer.shards["Beijing"] == 5 and rt.writer.state["version"] == before + 1
        check(rt.writer)
        rt.manage("arm", 5, 1, reseed=True)
        with patch("standby.set_sync", side_effect=RuntimeError("interrupted detach")):
            reject(lambda: rt.manage("disarm", 5))
        assert standby.pairs()["5"]["state"] == "detaching"
        standby.preflight(rt.writer)
        assert not standby.pairs()
        assert docker.guard(1).exists()
        assert (
            not rt.writer[5]
            .execute("SHOW synchronous_standby_names")
            .fetchone()["synchronous_standby_names"]
        )
        return audit(rt.writer)
    finally:
        rt.close()
        rt.writer.close()


def main():
    verify_project()
    if not __debug__ or (HOME / "routes").exists():
        raise ValueError("需要全新测试目录并启用断言")
    sample()
    with_media = os.getenv("READLAB_RELATIONAL_ONLY") != "1"
    compact = os.getenv("READLAB_COMPACT_TEST") == "1"
    docker.start(no_ha=with_media or compact, extras=not compact)
    with exclusive():
        c = Cluster()
        try:
            with standby.protection(c):
                standby.preflight(c)
                c.recover()
                root = "/disabled"
                if os.getenv("READLAB_RELATIONAL_ONLY") != "1":
                    root = media.upload()["root"]
                    media.verify(root)
                load(c, root)
                audit(c)
                if compact:
                    result = compact_checks(c)
                    (HOME / "result.json").write_text(json.dumps(result, indent=2))
                    print("四节点回归通过", result, flush=True)
                    return
                if with_media:
                    assert not standby.pairs()
                    root = media_checks(c, root)
                    c.close()
                    docker.start()
                    c.reload()
                assert len(standby.pairs()) == 2
                from service import status

                nodes = status(c)["nodes"]
                assert all(n["online"] and n["container"] == "running" for n in nodes)
                assert all(n["disk_available"] > 0 for n in nodes if n["role"] == "primary")
                print(check(c), flush=True)
                network(c)
                layouts(c)
                failover(c)
            expected = c.shards.copy()
            c.close()
            verify_project()
            compose("--profile", "extra", "stop")
            docker.start(extras=True)
            with standby.protection(c):
                c.recover()
                assert c.shards == expected
                for src in ("1", "2"):
                    wait_for(
                        lambda src=src: standby.synchronized(
                            standby.check_primary(int(src), standby.pairs()[src])
                        )
                    )
                audit(c)
                print("重建热备后的重复启停通过", flush=True)
                empty_failover(c)
                print(exercise(c), flush=True)
                load(c, root, replace=True)
                stop_node(2)
                standby.preflight(c)
                c.recover()
                assert c.shards["HongKong"] == 6
                check(c)
                result = audit(c)
                assert not read_state("changing", None)
                (HOME / "result.json").write_text(json.dumps(result, indent=2))
                print("独立样例核对通过", result)
        finally:
            c.close()


if __name__ == "__main__":
    main()
