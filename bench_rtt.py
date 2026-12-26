"""Paired Baseline, RBO and CBO latency sweep over simulated RTT."""

import argparse
import hashlib
import json
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone
from itertools import permutations
from math import ceil
from statistics import mean, median
from time import perf_counter_ns
from uuid import uuid4

from bench_parallel import Recorder, write_csv
from cluster import NODES, Cluster, exclusive
from dataset import ROOT
from runtime import Config, Runtime

STRATEGIES = ("baseline", "rbo", "cbo")
ORDERS = tuple(permutations(STRATEGIES))
WARMUPS = 2


def workload(db):
    # Pick an active user by median frequency, without looking at query cost.
    user = (
        db[1]
        .execute("""
        WITH activity AS (SELECT uid, count(*) n FROM reads GROUP BY uid)
        SELECT uid FROM activity ORDER BY n, uid
        OFFSET (SELECT count(*) / 2 FROM activity) LIMIT 1""")
        .fetchone()
    )
    if not user:
        raise ValueError("Beijing shard has no reads")
    until = db[1].execute("SELECT max(ts)+1 AS t FROM reads").fetchone()["t"]
    query = {
        "table": "reads",
        "region": "Beijing",
        "category": "technology",
        "size": 12,
    }
    return {
        "user": {**query, "uid": user["uid"]},
        "day": {**query, "since": until - 86_400_000, "until": until},
    }


def sample(rt, params, run_id, case, rep, origin):
    phase = "warmup" if rep < 0 else "measure"
    rid = f"{case}-{rep}"
    start = perf_counter_ns()
    result = rt.execute(
        "browse", params, source="benchmark", run_id=run_id, phase=phase, request_id=rid
    )
    end = perf_counter_ns()
    event = rt.metrics.events[rid]
    calls, plan = event["calls"], event["plan"]
    estimates = plan.get("estimated_ms", {})
    planning = [c for c in calls if c["tag"] in ("estimate", "distinct")]
    if rt.config.strategy == "cbo" and (planning or plan.get("stats") != "local"):
        raise RuntimeError(f"Expected local CBO planning for {rid}")
    meta = {"run_id": run_id, "case_id": case, "phase": phase, "round": rep}
    row = {
        **meta,
        "request_id": rid,
        "start_ns": start - origin,
        "strategy": rt.config.strategy,
        "rtt_ms": rt.config.rtt_ms,
        "latency_ms": (end - start) / 1e6,
        "server_ms": event["ms"],
        "planning_ms": event["planning_ms"],
        "after_plan_ms": round(event["ms"] - event["planning_ms"], 4),
        "lock_ms": event["lock_ms"],
        "merge_ms": event["merge_ms"],
        "simulated_ms": event["delay_ms"],
        "join": plan["join"],
        "est_direct_ms": estimates.get("direct"),
        "est_semi_ms": estimates.get("semi"),
        "calls": len(calls),
        "planning_calls": len(planning),
        "bytes": sum(c["sent"] + c["received"] for c in calls),
        "planning_bytes": sum(c["sent"] + c["received"] for c in planning),
        "rows": len(result["rows"]),
        "more": result["more"],
        "plan": json.dumps(plan, separators=(",", ":")),
    }
    for c in calls:
        delay = rt.config.delay(c["sent"] + c["received"]) * 1000
        if not c["ok"] or c["cache"] != "off" or abs(c["delay_ms"] - delay) > 0.001:
            raise RuntimeError(
                f"Unexpected node response or simulation delay for {rid}"
            )
    # Routing metadata varies across strategies; compare the complete ordered rows and paging.
    return row, [{**meta, **c} for c in calls], (result["rows"], result["more"])


def summarize(rows):
    first = rows[0]
    times = sorted(s["latency_ms"] for s in rows)
    return {
        **{k: first[k] for k in ("run_id", "case_id", "query", "strategy", "rtt_ms")},
        "samples": len(rows),
        "p50_ms": round(median(times), 4),
        "p95_ms": round(times[ceil(len(times) * 0.95) - 1], 4),
        "plan_p50_ms": round(median(s["planning_ms"] for s in rows), 4),
        "after_plan_p50_ms": round(median(s["after_plan_ms"] for s in rows), 4),
        "joins": json.dumps(Counter(s["join"] for s in rows), sort_keys=True),
        **{
            k: round(mean(r[k] for r in rows), 4)
            for k in (
                "calls",
                "planning_calls",
                "bytes",
                "planning_bytes",
                "simulated_ms",
            )
        },
    }


def run(db, opt):
    queries = workload(db)
    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%SZ") + "-rtt-" + uuid4().hex[:8]
    folder = ROOT / "results" / "runs" / run_id
    configs = {
        (rtt, strategy): Config(
            strategy=strategy,
            simulate=True,
            rtt_ms=rtt,
            bandwidth=opt.bandwidth,
            readers=1,
        )
        for rtt in opt.rtt
        for strategy in STRATEGIES
    }
    nodes = {
        i: db[i]
        .execute(
            """SELECT current_setting('server_version') AS version, count(*) AS reads FROM reads"""
        )
        .fetchone()
        for i in NODES
    }
    manifest = {
        "run_id": run_id,
        "utc": now.isoformat(),
        "nodes": nodes,
        "queries": queries,
        "warmups": WARMUPS,
        "samples": opt.samples,
        "orders_repeated": ORDERS,
        "configs": [asdict(cfg) for cfg in configs.values()],
        "source_sha256": {
            f: hashlib.sha256((ROOT / f).read_bytes()).hexdigest()
            for f in (
                "bench_rtt.py",
                "bench_parallel.py",
                "cluster.py",
                "service.py",
                "runtime.py",
                "planner.py",
                "planner_stats.py",
                "query_cache.py",
            )
        },
        "timing": "One client. Wall time of Runtime.execute, including planning. No HTTP.",
    }
    folder.mkdir(parents=True, exist_ok=False)
    (folder / "config.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(folder, flush=True)
    requests, calls, summaries, references = [], [], [], {}
    setup = []
    origin = perf_counter_ns()
    for rtt in opt.rtt:
        runtimes = {}
        try:
            for strategy in STRATEGIES:
                rt = Runtime(db, configs[rtt, strategy])
                rt.metrics = Recorder()
                runtimes[strategy] = rt
                if strategy == "cbo":
                    setup.append({"run_id": run_id, "rtt_ms": rtt, "stats_ms": rt.stats_ms})
            for name, params in queries.items():
                groups = {strategy: [] for strategy in STRATEGIES}
                for rep in range(-WARMUPS, opt.samples):
                    order = STRATEGIES if rep < 0 else ORDERS[rep % len(ORDERS)]
                    for strategy in order:
                        row, branch, page = sample(
                            runtimes[strategy],
                            params,
                            run_id,
                            f"{name}-{rtt}-{strategy}",
                            rep,
                            origin,
                        )
                        if not page[0] or page != references.setdefault(name, page):
                            raise RuntimeError(
                                "Empty or inconsistent page: " + row["request_id"]
                            )
                        row["query"] = name
                        requests.append(row)
                        calls.extend(branch)
                        if rep >= 0:
                            groups[strategy].append(row)
                for group in groups.values():
                    metrics = summarize(group)
                    summaries.append(metrics)
                    print(
                        name,
                        rtt,
                        metrics["strategy"],
                        metrics["joins"],
                        metrics["p50_ms"],
                        "ms",
                        flush=True,
                    )
        finally:
            for rt in runtimes.values():
                rt.close()
    write_csv(folder / "setup.csv", setup)
    write_csv(folder / "requests.csv", requests)
    write_csv(folder / "node_calls.csv", calls)
    write_csv(folder / "summary.csv", summaries)
    print(len(summaries) * opt.samples, "measured requests, all equivalent", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rtt",
        nargs="+",
        type=float,
        default=[0.0, 5.0, 10.0, 20.0, 50.0],
        help="RTTs in ms",
    )
    parser.add_argument(
        "--bandwidth", type=float, default=12_500_000, help="bytes per second"
    )
    parser.add_argument(
        "--samples", type=int, default=24, help="per query, strategy and RTT"
    )
    args = parser.parse_args()
    if args.samples < 1 or len(set(args.rtt)) != len(args.rtt):
        parser.error("positive sample count and distinct RTTs required")
    with exclusive():
        cluster = Cluster()
        try:
            cluster.recover()
            run(cluster, args)
        finally:
            cluster.close()
