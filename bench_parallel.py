"""Three cumulative configurations on the same warm, cross-shard read workload."""

import argparse
import csv
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone
from itertools import permutations
from math import ceil
from threading import Barrier
from time import perf_counter_ns
from uuid import uuid4

import psycopg

from dataset import HOME, ROOT
from runtime import Config, Metrics, Runtime
from standby import coordinator


class Recorder(Metrics):
    """Keep each trial independent of the dashboard's rolling history limit."""

    def __init__(self):
        super().__init__()
        self.events = {}

    def record(self, event):
        super().record(event)
        with self.lock:
            self.events[event["id"]] = event


def write_csv(path, rows):
    with path.open("x", newline="", encoding="utf8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)


def summarize(rows, calls):
    times = sorted(r["latency_ms"] for r in rows if r["ok"])
    spans = {}
    for r in rows:
        start, end = spans.get(r["round"], (r["start_ns"], r["end_ns"]))
        spans[r["round"]] = min(start, r["start_ns"]), max(end, r["end_ns"])
    seconds = sum(end - start for start, end in spans.values()) / 1e9
    return {
        "requests": len(rows),
        "errors": len(rows) - len(times),
        "seconds": round(seconds, 6),
        "qps": round(len(times) / seconds, 2),
        "mean_ms": round(sum(times) / len(times), 6) if times else None,
        "max_ms": times[-1] if times else None,
        "mean_lock_ms": round(sum(r["lock_ms"] for r in rows if r["ok"]) / len(times), 6)
        if times
        else None,
        **{
            f"p{p}_ms": times[ceil(p * len(times) / 100) - 1] if times else None
            for p in (50, 95, 99)
        },
        "calls": len(calls),
        "sql": sum(c["sql"] for c in calls),
        "bytes": sum(c["sent"] + c["received"] for c in calls),
        **{k: sum(c["cache"] == k for c in calls) for k in ("hit", "miss", "fallback")},
    }


def trial(db, config, queries, clients, cycles, run_id, case, rep, reference, origin):
    rt = Runtime(db, config)
    rt.metrics = Recorder()
    gate = Barrier(clients)

    # Each client reads the same pages in a different cyclic order, without
    # pausing between requests. Validate the results outside the timed region.
    def worker(index, phase, count):
        samples = []
        gate.wait(timeout=30)
        for j in range(count * len(queries)):
            page = (j + index) % len(queries)
            rid = f"{rep}-{case}-{phase}-{index}-{j}"
            start = perf_counter_ns()
            try:
                result = rt.execute(
                    "browse",
                    queries[page],
                    request_id=rid,
                    source="benchmark",
                    run_id=run_id,
                    phase=phase,
                )
                error = ""
            except (psycopg.Error, OSError, RuntimeError, ValueError) as exc:
                result, error = None, type(exc).__name__
            end = perf_counter_ns()
            samples.append((rid, index, page, start, end, result, error))
        return samples

    requests, calls = [], []
    try:
        with ThreadPoolExecutor(max_workers=clients) as pool:
            for phase, count in (("warmup", 2), ("measure", cycles)):
                jobs = [pool.submit(worker, i, phase, count) for i in range(clients)]
                samples = [sample for job in jobs for sample in job.result()]
                for rid, client, page, start, end, result, error in samples:
                    event = rt.metrics.events[rid]
                    branches = event["calls"]
                    if not error:
                        if result != reference[page]:
                            error = "ResultMismatch"
                        elif {c["node"] for c in branches if c["tag"] == "scan"} != set(
                            db.read_nodes
                        ):
                            error = "MissingNode"
                        elif any(c["cache"] == "fallback" for c in branches):
                            error = "RedisFallback"
                        elif phase == "measure" and any(
                            c["cache"]
                            != (
                                "hit"
                                if config.redis and rt.agents[c["node"]].cache.client
                                else "off"
                            )
                            for c in branches
                        ):
                            error = "UnexpectedCacheState"
                    meta = {
                        "run_id": run_id,
                        "case_id": case,
                        "round": rep,
                        "phase": phase,
                    }
                    requests.append(
                        dict(
                            **meta,
                            request_id=rid,
                            client=client,
                            page=page,
                            start_ns=start - origin,
                            end_ns=end - origin,
                            latency_ms=round((end - start) / 1e6, 6),
                            ok=not error,
                            error=error,
                            rows=len(result["rows"]) if result else 0,
                            server_ms=event["ms"],
                            lock_ms=event["lock_ms"],
                            planning_ms=event["planning_ms"],
                            merge_ms=event["merge_ms"],
                            plan=json.dumps(event["plan"], separators=(",", ":")),
                        )
                    )
                    for call in branches:
                        calls.append(dict(**meta, **call))
    finally:
        rt.close()
    return requests, calls


def run(db, opt):
    # Intra-query fans out to both PG nodes. Inter-query admits one reader
    # per client. Only the third configuration adds the two node caches.
    base = {"strategy": "rbo", "readers": opt.clients}
    configs = {
        "serial": Config(**base),
        "parallel": Config(**base, intra=True, inter=True),
        "parallel_redis": Config(**base, intra=True, inter=True, redis=True),
    }
    queries = [{"table": "reads", "offset": i * 12, "size": 12} for i in range(4)]
    orders = list(permutations(configs))
    schedule = [orders[i % len(orders)] for i in range(opt.rounds)]
    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8]
    folder = (HOME if (HOME / "test.json").exists() else ROOT) / "results" / "runs" / run_id
    folder.mkdir(parents=True, exist_ok=False)
    nodes = {
        i: db[i]
        .execute(
            """SELECT current_setting('server_version') AS pg_version,
                  (SELECT count(*) FROM users) AS users, (SELECT count(*) FROM reads) AS reads,
                  (SELECT count(*) FROM articles) AS articles"""
        )
        .fetchone()
        for i in db.read_nodes
    }
    manifest = {
        "run_id": run_id,
        "utc": now.isoformat(),
        "nodes": nodes,
        "directory": db.shards,
        "sites": db.state["sites"],
        "clients": opt.clients,
        "cycles_per_client": opt.cycles,
        "warmup_cycles": 2,
        "queries": queries,
        "schedule": schedule,
        "configs": {k: asdict(v) for k, v in configs.items()},
        "source_sha256": {
            name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
            for name in (
                "bench_parallel.py",
                "cluster.py",
                "runtime.py",
                "planner.py",
                "service.py",
                "query_cache.py",
            )
        },
        "timing": "Runtime.execute wall time including lock wait; no HTTP. Relative monotonic timestamps.",
    }
    (folder / "config.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(folder, flush=True)
    check = Runtime(db, configs["serial"])
    try:
        reference = [check.execute("browse", q) for q in queries]
    finally:
        check.close()
    if not all(r["rows"] for r in reference):
        raise ValueError("Each of the four pages must be nonempty")
    origin = perf_counter_ns()
    requests, calls, rounds = [], [], []
    for rep, cases in enumerate(schedule, 1):
        for case in cases:
            rows, group = trial(
                db,
                configs[case],
                queries,
                opt.clients,
                opt.cycles,
                run_id,
                case,
                rep,
                reference,
                origin,
            )
            requests.extend(rows)
            calls.extend(group)
            measurement = summarize(
                [r for r in rows if r["phase"] == "measure"],
                [c for c in group if c["phase"] == "measure"],
            )
            rounds.append(dict(case_id=case, round=rep, **measurement))
            print(
                rep,
                case,
                measurement["qps"],
                "qps",
                measurement["errors"],
                "errors",
                flush=True,
            )
    requests.sort(key=lambda r: r["start_ns"])
    write_csv(folder / "requests.csv", requests)
    write_csv(folder / "node_calls.csv", [{"returned": None, **call} for call in calls])
    write_csv(folder / "rounds.csv", rounds)
    summary = []
    for case in configs:

        def measured(items, case=case):
            return [r for r in items if r["case_id"] == case and r["phase"] == "measure"]

        summary.append(dict(case_id=case, **summarize(measured(requests), measured(calls))))
    write_csv(folder / "summary.csv", summary)
    if any(not r["ok"] for r in requests):
        raise SystemExit("Invalid comparison. See requests.csv for warmup or measurement errors.")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, default=4, choices=range(2, 17))
    parser.add_argument(
        "--cycles",
        type=int,
        default=64,
        help="cycles of four pages per client per round",
    )
    parser.add_argument("--rounds", type=int, default=6)
    options = parser.parse_args()
    if min(options.cycles, options.rounds) < 1:
        parser.error("cycles and rounds must be positive")
    with coordinator() as cluster:
        run(cluster, options)
