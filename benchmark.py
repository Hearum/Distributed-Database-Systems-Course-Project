"""Warm, paired comparison. Both paths return the same article rows and lifetime counters."""

import json
import math
import statistics
from collections import Counter
from datetime import date, timedelta
from time import perf_counter_ns

from cluster import GRAINS
from engine import stamp, windows
from runtime import Query
from service import browse, details, ranking
from standby import coordinator


def examples(c):
    for i in c.read_nodes:
        row = (
            c[i]
            .execute("""SELECT uid,aid,region,to_timestamp(r.ts/1000.0)::date AS day
                            FROM reads r JOIN users u USING(uid) ORDER BY r.ts DESC,r.id LIMIT 1""")
            .fetchone()
        )
        if row:
            return (
                str(row["day"]),
                {"table": "reads", "uid": row["uid"], "region": row["region"]},
                row["aid"],
            )
    raise ValueError("没有阅读记录，无法选择实验样例")


def direct(c, g, d):
    p = windows(date.fromisoformat(d))[g]
    end = (
        (p + timedelta(days=32)).replace(day=1)
        if g == "monthly"
        else p + timedelta(days=7 if g == "weekly" else 1)
    )
    q = c if isinstance(c, Query) else Query(c)

    def aggregate(i):
        rows = q.select(
            i,
            """SELECT aid,count(*) AS n FROM reads
                           WHERE ts >= %s AND ts < %s GROUP BY aid""",
            (stamp(p), stamp(end)),
            tag="aggregate",
        )
        return {row["aid"]: row["n"] for row in rows}

    sums = Counter()
    for counts in q.parallel(q.cluster.read_nodes, aggregate).values():
        sums.update(counts)
    top = sorted(sums, key=lambda a: (-sums[a], a))[:5]
    full = details(c, top)
    return [dict(full[a], hits=sums[a]) for a in top]


def timed(fn):
    t = perf_counter_ns()
    data = fn()
    return data, round((perf_counter_ns() - t) / 1e6, 4)


def summary(samples):
    return {
        "median_ms": statistics.median(samples),
        "p95_ms": sorted(samples)[math.ceil(len(samples) * 0.95) - 1],
        "samples_ms": samples,
    }


def bench(c):
    day, filtered, _ = examples(c)
    report = {"day": day, "warmups": 3, "repetitions": 31}
    for g in GRAINS:
        samples = {"direct": [], "rank": []}
        jobs = {
            "direct": lambda g=g: direct(c, g, day),
            "rank": lambda g=g: ranking(c, g, day)["rows"],
        }
        for k in range(-3, 31):
            results = {}
            for method in ["direct", "rank"] if k % 2 == 0 else ["rank", "direct"]:
                results[method], ms = timed(jobs[method])
                if k >= 0:
                    samples[method].append(ms)
            if results["direct"] != results["rank"]:
                raise AssertionError(g)
        report[g] = {name: summary(values) for name, values in samples.items()}
        report[g]["top5"] = [[r["aid"], r["hits"]] for r in results["rank"]]
    for key, q in {
        "user": {"table": "users"},
        "article": {"table": "articles"},
        "join": {"table": "reads"},
        "filtered": filtered,
        "empty": dict(filtered, since=0, until=0),
    }.items():
        times = [timed(lambda q=q: browse(c, q))[1] for _ in range(34)]
        report[key] = dict(
            summary(times[3:]),
            params=q,
            returned=len(browse(c, q)["rows"]),
            expected_empty=key == "empty",
        )
    return report


def bench_redis(c):
    """Measure the same read path as HTTP. Only Redis is cold on a miss."""
    from runtime import Config, Runtime

    day, filtered, aid = examples(c)
    cases = {g: ("rank", {"grain": g, "day": day}) for g in GRAINS}
    cases.update(
        join=("browse", {"table": "reads"}),
        filtered=("browse", filtered),
        article=("article", {"aid": aid}),
    )
    report = {"day": day, "warmups": 3, "repetitions": 31, "queries": {}}
    modes = ("off", "miss", "hit")
    runtimes = {mode: Runtime(c, Config(redis=mode != "off")) for mode in modes}
    try:
        for name, (path, params) in cases.items():
            samples = {mode: [] for mode in modes}
            first = runtimes["hit"].execute(path, params)
            for k in range(-report["warmups"], report["repetitions"]):
                runtimes["miss"].invalidate()
                shift = k % len(modes)
                for mode in modes[shift:] + modes[:shift]:
                    runtime = runtimes[mode]
                    result, elapsed = timed(
                        lambda runtime=runtime, path=path, params=params: runtime.execute(
                            path, params
                        )
                    )
                    calls = runtime.metrics.snapshot()["recent"][0]["calls"]
                    if any(
                        call["cache"]
                        != (mode if runtime.agents[call["node"]].cache.client else "off")
                        for call in calls
                    ):
                        raise RuntimeError(f"{name}: 节点缓存未处于预期状态 {mode}")
                    if result != first:
                        raise AssertionError(f"{name}: Redis result mismatch")
                    if k >= 0:
                        samples[mode].append(elapsed)
            report["queries"][name] = dict(
                params=params,
                returned=len(first.get("rows", [first])),
                **{m: summary(samples[m]) for m in modes},
            )
    finally:
        for runtime in runtimes.values():
            runtime.close()
    return report


if __name__ == "__main__":
    with coordinator() as c:
        print(json.dumps(bench(c), indent=2))
