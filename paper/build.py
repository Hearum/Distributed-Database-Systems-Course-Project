"""Offline report build. Python 3.10+, XeLaTeX with ctex, pgfplots and Fandol."""

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from diagnostics import compute
from measurements import deltas, median, new, old, parallel, setup
from operations import measured

paper = Path(__file__).resolve().parent
args = argparse.ArgumentParser()
args.add_argument("--team", type=Path, help="JSON pairs of name and student ID")
args.add_argument("--output", type=Path, default=paper.parent / "Report-and-Manual.pdf")
opt = args.parse_args()
team_file = opt.team or paper / "team.json"
team = json.loads(team_file.read_text(encoding="utf8")) if opt.team or team_file.exists() else []
if team:
    assert len(team) == 2
    for name, number, *_ in team:
        assert name.isalpha() and str(number).isdigit()


def load(name):
    return json.loads((paper.parent / "results" / "validation" / (name + ".json")).read_text())


audit, deployment, timing = load("audit"), load("deployment"), load("load")
assert audit["primary"] == audit["restored"] and audit["secondary"] == audit["secondary_shuffled"]
assert all(all(r.values()) for r in load("writes").values())
assert all(d["mismatches"] == 0 for d in audit.values())
assert sum(n["tables"]["reads"] for n in deployment["nodes"]) == 1_000_000
assert all(r["size"] == 97571328 for r in parallel.values())
assert sorted(r["sql"] for r in parallel.values()) == [0, 18432, 18432]
assert parallel["parallel_redis"]["hit"] == 18432
assert round(median(deltas), 1) == 38.6 and round(median(setup), 2) == 124.80
codes = ["baseline", "rbo", "cbo"]
workloads = ["user", "day"]
data = compute()
data.update(measured())
data["prevPtail"] = f"{old['user', 100, 20, 'cbo']['p95']:.2f}"
for name, vals in [
    ("lead", team[0] if team else ["项目负责人", ""]),
    ("partner", team[1] if team else ["项目组员", ""]),
]:
    data[name + "Name"] = vals[0]
    data[name + "ID"] = str(vals[1])
for q in workloads:
    for key in codes:
        r = new[q, 100, 20, key]
        data[q + key + "Time"] = f"{r['p50']:.2f}"
        data[q + key + "Bytes"] = f"{r['size']:,}"
        for bw, word in [(50, "Low"), (100, "Mid"), (1000, "High")]:
            data[q + key + word] = " ".join(
                f"({rt},{new[q, bw, rt, key]['p50']:.4f})" for rt in (0, 5, 10, 20, 50)
            )
for ver, results in [("prev", old), ("now", new)]:
    r = results["user", 100, 20, "cbo"]
    data[ver + "Plan"] = f"{r['plan']:.2f}"
    data[ver + "Full"] = f"{r['p50']:.2f}"
for name, ref in [("serial", "serial"), ("parallel", "parallel"), ("warm", "parallel_redis")]:
    t = parallel[ref]
    for field, code in [("qps", "Rate"), ("p50", "Half"), ("p95", "Tail"), ("worst", "Max")]:
        data[name + code] = f"{t[field]:,.2f}"
data["hdfsLoad"] = f"{timing['hdfs']['seconds']:.2f}"
data["pgLoad"] = f"{timing['database']['total']:.2f}"
with tempfile.TemporaryDirectory(
    prefix=".readlab-report-", dir=os.environ.get("READLAB_BUILD_TMP", paper)
) as tmp:
    out = Path(tmp)
    (out / "measured.tex").write_text(
        "\n".join("\\newcommand{\\" + key + "}{" + v + "}" for key, v in data.items()),
        encoding="utf8",
    )
    env = dict(os.environ, TEXINPUTS=str(out) + os.pathsep + os.environ.get("TEXINPUTS", ""))
    for _ in range(2):
        run = subprocess.run(
            [
                "xelatex",
                "-interaction=nonstopmode",
                "-halt-on-error",
                "-file-line-error",
                "-output-directory=" + str(out),
                "report.tex",
            ],
            cwd=paper,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        if run.returncode:
            print(run.stdout[-2200:])
            raise SystemExit(run.returncode)
    log = (out / "report.log").read_text(errors="replace")
    for line in log.splitlines():
        if "Overfull" in line or "Missing character" in line or "undefined references" in line:
            print(line)
    shutil.copyfile(out / "report.pdf", opt.output)
    print("Saved", opt.output)
