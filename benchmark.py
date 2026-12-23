"""Warm, paired comparison. Both paths return the same article rows and lifetime counters."""

from collections import Counter
from datetime import date, timedelta
import json
import math
import statistics
from time import perf_counter_ns
from cluster import Cluster, NODES, exclusive
from engine import windows, stamp, GRAINS
from service import details, ranking, browse

DAY = "2017-12-19"


def direct(c, g, d):
    p = windows(date.fromisoformat(d))[g]
    end = (
        (p + timedelta(days=32)).replace(day=1)
        if g == "monthly"
        else p + timedelta(days=7 if g == "weekly" else 1)
    )
    sums = Counter()
    for i in NODES:
        part = c[i].execute(
            """SELECT aid,count(*) AS n FROM reads
            WHERE ts >= %s AND ts < %s GROUP BY aid""",
            (stamp(p), stamp(end)),
        )
        sums.update({row["aid"]: row["n"] for row in part})
    top = sorted(sums, key=lambda a: (-sums[a], a))[:5]
    full = details(c, top)
    return [dict(full[a], hits=sums[a]) for a in top]


def timed(fn):
    t = perf_counter_ns()
    data = fn()
    return data, round((perf_counter_ns() - t) / 1e6, 4)


def summary(samples):
    return dict(
        median_ms=statistics.median(samples),
        p95_ms=sorted(samples)[math.ceil(len(samples) * 0.95) - 1],
        samples_ms=samples,
    )


def bench(c):
    report = dict(day=DAY, warmups=3, repetitions=31)
    for g in GRAINS:
        samples = {"direct": [], "rank": []}
        jobs = dict(
            direct=lambda: direct(c, g, DAY), rank=lambda: ranking(c, g, DAY)["rows"]
        )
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
    for key, q in dict(
        user={"table": "users"},
        article={"table": "articles"},
        join={"table": "reads"},
        filtered={"table": "reads", "uid": 1, "region": "Beijing"},
    ).items():
        times = [timed(lambda: browse(c, q))[1] for _ in range(34)]
        report[key] = summary(times[3:])
    return report


if __name__ == "__main__":
    with exclusive():
        c = Cluster()
        c.recover()
        print(json.dumps(bench(c), indent=2))
