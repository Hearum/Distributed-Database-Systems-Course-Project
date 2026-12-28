"""Recompute the report tables from the supplied request and node logs, offline."""
import csv
import json
from collections import Counter, defaultdict
from math import ceil
from pathlib import Path
from statistics import median

root = Path(__file__).resolve().parents[1] / "results" / "runs"


def read(path):
    with path.open(encoding="utf8", newline="") as f:
        return list(csv.DictReader(f))


def measured(path):
    return [r for r in read(path) if r["phase"] == "measure"]


def sweep(path):
    cases = {}
    startup = []
    runs = sorted({x["run_id"] for x in read(root / path / "comparison.csv")})
    for name in runs:
        p = root / name
        config = json.loads((p / "config.json").read_text())
        bw = config["configs"][0]["bandwidth"] // 125000
        if (p / "setup.csv").is_file():
            startup.extend(float(x["stats_ms"]) for x in read(p / "setup.csv"))
        requests = measured(p / "requests.csv")
        calls = defaultdict(list)
        for call in measured(p / "node_calls.csv"):
            assert call["ok"] == "True"
            calls[call["request_id"]].append(call)
        assert len(requests) == len(calls) == len({r["request_id"] for r in requests})
        grouped = defaultdict(list)
        for req in requests:
            branch = calls[req["request_id"]]
            assert len(branch) == int(req["calls"])
            assert int(req["bytes"]) == sum(int(x["sent"]) + int(x["received"]) for x in branch)
            assert req["rows"] == "12" and req["more"] == "True"
            key = req["query"], bw, int(float(req["rtt_ms"])), req["strategy"]
            grouped[key].append(req)
        for k, batch in grouped.items():
            assert len(batch) == 24 and k not in cases
            assert len({r["join"] for r in batch}) == 1
            times = sorted(float(r["latency_ms"]) for r in batch)
            cases[k] = dict(p50=median(times), p95=times[ceil(.95 * len(times)) - 1],
                            plan=median(float(r["planning_ms"]) for r in batch),
                            join=batch[0]["join"], n=len(times), calls=int(batch[0]["calls"]),
                            size=int(batch[0]["bytes"]), extra=sum(int(r["planning_calls"]) for r in batch))
    assert len(cases) == 90
    return cases, startup


def concurrent():
    run = root / "20261226T142251Z-2bb852b9"
    requests, calls = measured(run / "requests.csv"), measured(run / "node_calls.csv")
    assert len({r["request_id"] for r in requests}) == len(requests)
    result = {}
    for name in ("serial", "parallel", "parallel_redis"):
        batch = [r for r in requests if r["case_id"] == name]
        nodes = [r for r in calls if r["case_id"] == name]
        assert all(r["ok"] == "True" for r in batch + nodes)
        elapsed = 0
        for idx in range(1, 7):
            trial = [r for r in batch if int(r["round"]) == idx]
            assert len(trial) == 1024
            elapsed += max(int(r["end_ns"]) for r in trial) - min(int(r["start_ns"]) for r in trial)
        times = sorted(float(r["latency_ms"]) for r in batch)
        result[name] = dict(qps=len(batch) * 1e9 / elapsed, p50=times[ceil(.50*len(batch))-1],
                            p95=times[ceil(.95*len(batch))-1], worst=times[-1],
                            wait=float(max(batch, key=lambda r: float(r["latency_ms"]))["lock_ms"]),
                            slow=sum(ms > 100 for ms in times), hit=sum(r["cache"] == "hit" for r in nodes),
                            sql=sum(int(r["sql"]) for r in nodes),
                            size=sum(int(r["sent"]) + int(r["received"]) for r in nodes))
    return result


new, setup = sweep("query-network-local")
old, _ = sweep("query-network")
parallel = concurrent()
keys = {key[:3] for key in new}
wins = Counter(min(("baseline", "rbo", "cbo"), key=lambda name: new[(*key, name)]["p50"]) for key in keys)
deltas = [100 * (1-new[k]["p50"]/old[k]["p50"]) for k in new if k[-1] == "cbo"]
assert [wins[k] for k in ("cbo", "rbo", "baseline")] == [15, 14, 1]
assert len(setup) == 15 and sum(d > 0 for d in deltas) == 27
assert all(new[k]["extra"] == 0 and old[k]["extra"] == 4*24 for k in new if k[-1] == "cbo")
if __name__ == "__main__":
    print(wins, median(setup), median(deltas), parallel)
