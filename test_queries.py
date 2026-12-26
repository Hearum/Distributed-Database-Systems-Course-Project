"""Read-only checks for a loaded pair. No benchmark loops or performance thresholds."""

import json
from concurrent.futures import ThreadPoolExecutor
from itertools import product
from unittest.mock import patch

from redis import ConnectionError as CacheDisconnected

from benchmark import direct, examples
from cluster import Cluster, exclusive
from planner_stats import Catalog
from runtime import Config, Query, Runtime


def data(page):
    return [{k: v for k, v in row.items() if k != "source"} for row in page["rows"]], page["more"]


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
                if (
                    strategy == "cbo"
                    and params["table"] == "reads"
                    and event["plan"]["join"] != "local"
                ):
                    assert event["plan"]["stats"] == "local"
                    assert len(event["plan"]["estimated_ms"]) == 2
                if strategy == "baseline":
                    reference.append(actual)
                else:
                    assert actual == reference[index], (strategy, params)
            assert reference[-2] == ([], False)
            if strategy == "cbo":
                stats = rt.catalog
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
                    assert rt.metrics.snapshot()["recent"][0]["plan"]["stats"] == "unavailable"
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
                assert event["ok"] and {c["node"] for c in event["calls"]} == {1, 2}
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
        agent = rt.agents[2]
        with patch.object(agent, "select", side_effect=RuntimeError("injected failure")):
            try:
                rt.execute("browse", params)
            except RuntimeError as exc:
                assert str(exc) == "injected failure"
            else:
                raise AssertionError("incomplete page returned")
        first = rt.execute("browse", params)
        assert all(c["cache"] == "miss" for c in last().values())
        assert rt.execute("browse", params) == first
        assert all(
            c["cache"] == "hit" and c["delay_ms"] > 0 and not c["sql"] for c in last().values()
        )
        with patch.object(agent.cache.client, "get", side_effect=CacheDisconnected()):
            assert rt.execute("browse", params) == first
            assert last()[2]["cache"] == "fallback" and last()[1]["cache"] == "hit"
            rt.invalidate()
        assert rt.execute("browse", params) == first
        assert all(c["cache"] == "miss" for c in last().values())
        for key in agent.cache.client.scan_iter(match=agent.cache.prefix + "*"):
            assert agent.cache.client.ttl(key) > 0
            agent.cache.client.expire(key, 0)
        assert rt.execute("browse", params) == first
        assert last()[2]["cache"] == "miss"
    finally:
        rt.close()
    return {
        "queries": len(cases),
        "local_cbo": True,
        "plans": plans,
        "parallel_combinations": 4,
        "rank_matches": True,
        "simulated_delay": True,
        "cache_hit": True,
        "fallback": True,
        "expiry": True,
        "partial_failure": True,
    }


if __name__ == "__main__":
    with exclusive():
        c = Cluster()
        try:
            c.recover()
            print(json.dumps(check(c), indent=2))
        finally:
            c.close()
