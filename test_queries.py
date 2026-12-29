"""Read-only checks for initial, migrated and promoted shard layouts."""

import json
from concurrent.futures import ThreadPoolExecutor
from itertools import product
from unittest.mock import patch

from redis import ConnectionError as CacheDisconnected

from benchmark import direct, examples
from cluster import CATEGORIES, initial
from planner_stats import Catalog
from runtime import Config, Query, Runtime
from standby import coordinator


def data(page):
    return [{k: v for k, v in row.items() if k != "source"} for row in page["rows"]], page["more"]


def check_plan(db, params, event):
    strategy = event["plan"]["strategy"]
    if params["table"] not in ("users", "reads"):
        return
    region = params.get("region", "").replace(" ", "")
    nodes = set(db.read_nodes) if not region or strategy == "baseline" else {db.shards[region]}
    scans = [c["node"] for c in event["calls"] if c["tag"] == "scan"]
    assert sorted(scans) == sorted(nodes)
    if params["table"] != "reads" or strategy != "cbo":
        return
    categories = [params["category"]] if params.get("category") else CATEGORIES
    remote = sum(any(i not in db.replicas(k) for k in categories) for i in nodes)
    plan = event["plan"]
    if remote:
        assert plan["stats"] == "local"
        assert len(plan["estimated_ms"]) == 2**remote
        assert plan["estimated_ms"][plan["choice"]] == min(plan["estimated_ms"].values())
    else:
        assert plan["join"] == "local"
    if db.shards == initial() and params.get("category") == "technology" and not region:
        assert set(plan["estimated_ms"]) == {"direct", "semi"}


def check(db):
    day, filtered, aid = examples(db)
    cases = [
        dict(filtered, offset=1),
        {"table": "users", "region": "Hong Kong", "offset": 1},
        {"table": "articles", "category": "science"},
        {"table": "be_read", "aid": aid},
        {"table": "reads", "category": "technology", "uid": filtered["uid"]},
        {"table": "reads", "category": "technology", "offset": 2},
        {"table": "reads", "region": "Hong Kong", "category": "technology", "size": 3},
        {"table": "reads", "category": "science", "uid": filtered["uid"]},
        {"table": "reads", "until": 0, "since": 0},
        {"table": "reads"},
    ]
    reference = []
    plans = {}
    for strategy in ("baseline", "rbo", "cbo"):
        rt = Runtime(db, Config(strategy=strategy, intra=True))
        try:
            assert (rt.catalog is not None) == (strategy == "cbo")
            plans[strategy] = []
            for index, params in enumerate(cases):
                with patch.object(Catalog, "collect", side_effect=AssertionError("query refresh")):
                    actual = data(rt.execute("browse", params))
                event = rt.metrics.snapshot()["recent"][0]
                plans[strategy].append(event["plan"]["join"])
                assert all(
                    c["tag"] in {"scan", "catalog", "keys", "complete"} for c in event["calls"]
                )
                check_plan(db, params, event)
                if strategy == "baseline":
                    reference.append(actual)
                else:
                    assert actual == reference[index], (strategy, params)
            assert reference[-2] == ([], False)
            if strategy == "cbo":
                assert set(rt.catalog.regions) == {"Beijing", "HongKong"}
                for stats in rt.catalog.regions.values():
                    assert stats.reads == sum(stats.histogram)
                    assert stats.cardinality({"since": 1, "until": 0}) == 0
                    assert stats.cardinality({"until": stats.first}) == 0
                    assert stats.cardinality({"id": "x"}) <= 1
                    assert all(
                        abs(stats.cardinality({"uid": str(uid)}) - count) < 1e-6
                        for uid, count in stats.users.hot.items()
                    )
                # No snapshot: use the RBO choice and still get the same page.
                with patch.object(rt, "catalog", None):
                    assert data(rt.execute("browse", cases[4])) == reference[4]
                    plan = rt.metrics.snapshot()["recent"][0]["plan"]
                    assert plan["join"] == "local" or plan["stats"] == "unavailable"
        finally:
            rt.close()
    for intra, inter in product((False, True), repeat=2):
        rt = Runtime(db, Config(intra=intra, inter=inter, simulate=intra, rtt_ms=2))
        try:
            with ThreadPoolExecutor(2) as pool:
                results = list(pool.map(lambda _, rt=rt: rt.execute("browse", cases[-1]), range(2)))
            assert all(data(r) == reference[-1] for r in results)
            info = rt.metrics.snapshot()
            assert info["requests"]["count"] == 2
            for event in info["recent"]:
                assert event["ok"]
                check_plan(db, cases[-1], event)
                if db.shards == initial():
                    assert {c["node"] for c in event["calls"]} == {1, 2}
                for call in event["calls"]:
                    expected = (
                        1000 * rt.config.delay(call["sent"] + call["received"]) if intra else 0
                    )
                    assert abs(call["delay_ms"] - expected) < 0.001
            rank = rt.execute("rank", {"grain": "daily", "day": day})
            assert rank["rows"] == direct(Query(db, rt), "daily", day)
        finally:
            rt.close()

    rt = Runtime(db, Config(redis=True, intra=True, simulate=True, rtt_ms=1))
    params = {"table": "users", "size": 1}

    def last():
        return {x["node"]: x for x in rt.metrics.snapshot()["recent"][0]["calls"]}

    try:
        # A failed branch cannot publish the other branch to Redis.
        cached = {i for i in db.read_nodes if rt.agents[i].cache.client is not None}
        if db.shards == initial():
            assert cached == {1, 2}
        target = max(cached or db.read_nodes)
        agent = rt.agents[target]
        with patch.object(agent, "select", side_effect=RuntimeError("injected failure")):
            try:
                rt.execute("browse", params)
            except RuntimeError as exc:
                assert str(exc) == "injected failure"
            else:
                raise AssertionError("incomplete page returned")
        first = rt.execute("browse", params)
        assert all(c["cache"] == ("miss" if i in cached else "off") for i, c in last().items())
        assert rt.execute("browse", params) == first
        assert all(
            c["cache"] == ("hit" if i in cached else "off")
            and c["delay_ms"] > 0
            and bool(c["sql"]) == (i not in cached)
            for i, c in last().items()
        )
        if cached:
            with patch.object(agent.cache.client, "get", side_effect=CacheDisconnected()):
                assert rt.execute("browse", params) == first
                assert last()[target]["cache"] == "fallback"
                assert all(last()[i]["cache"] == "hit" for i in cached - {target})
            rt.invalidate()
            assert rt.execute("browse", params) == first
            assert all(last()[i]["cache"] == "miss" for i in cached)
            for key in agent.cache.client.scan_iter(match=agent.cache.prefix + "*"):
                assert agent.cache.client.ttl(key) > 0
                agent.cache.client.expire(key, 0)
            assert rt.execute("browse", params) == first
            assert last()[target]["cache"] == "miss"
    finally:
        rt.close()
    return {
        "queries": len(cases),
        "local_cbo": True,
        "plans": plans,
        "parallel_combinations": 4,
        "rank_matches": True,
        "simulated_delay": True,
        "cache_nodes": sorted(cached),
        "cache_hit": True if cached else None,
        "fallback": True if cached else None,
        "expiry": True if cached else None,
        "partial_failure": True,
    }


if __name__ == "__main__":
    with coordinator() as c:
        print(json.dumps(check(c), indent=2))
