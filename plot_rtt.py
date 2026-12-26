"""Combine comparable bench_rtt runs and plot end-to-end coordinator latency."""

import argparse
import csv
import json
from math import ceil
from pathlib import Path


def combine(folders):
    rows = []
    reference = None
    seen = set()
    for folder in folders:
        meta = json.loads((folder / "config.json").read_text())
        configs = meta["configs"]
        bandwidths = {config["bandwidth"] for config in configs}
        if len(bandwidths) != 1:
            raise ValueError(f"Expected one bandwidth in {folder}")
        bandwidth = bandwidths.pop()
        conditions = [
            {k: v for k, v in item.items() if k != "bandwidth"} for item in configs
        ]
        study = (
            meta["queries"],
            meta["nodes"],
            meta["source_sha256"],
            meta["samples"],
            conditions,
        )
        if reference is not None and study != reference:
            raise ValueError("Queries, data, source or experiment settings differ")
        reference = study
        if bandwidth in seen:
            raise ValueError("Duplicate bandwidth")
        seen.add(bandwidth)
        expected = {
            (name, c["strategy"], c["rtt_ms"])
            for name in meta["queries"]
            for c in configs
        }
        with (folder / "summary.csv").open(newline="") as f:
            for row in csv.DictReader(f):
                if (
                    row["run_id"] != meta["run_id"]
                    or int(row["samples"]) != meta["samples"]
                ):
                    raise ValueError(f"Unexpected samples in {folder}")
                expected.remove((row["query"], row["strategy"], float(row["rtt_ms"])))
                rows.append({"bandwidth_mbps": bandwidth * 8 / 1e6, **row})
        if expected:
            raise ValueError(f"Incomplete run in {folder}")
    return sorted(
        rows,
        key=lambda r: (
            r["bandwidth_mbps"],
            r["query"],
            float(r["rtt_ms"]),
            r["strategy"],
        ),
    )


def chart(rows, output):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    bands = sorted({r["bandwidth_mbps"] for r in rows})
    rtts = sorted({float(r["rtt_ms"]) for r in rows})
    queries = {"user": "Single user", "day": "Last 24 hours"}
    ink, muted = "#162f45", "#455e74"
    colors = {"baseline": "#657288", "rbo": "#007e73", "cbo": "#cc501f"}
    markers = {"baseline": "s", "rbo": "o", "cbo": "^"}
    plt.rcParams.update(
        {
            "font.size": 10,
            "text.color": ink,
            "axes.labelcolor": muted,
            "xtick.color": muted,
            "ytick.color": muted,
        }
    )
    width = max(9, 4.4 * len(bands))
    fig, axes = plt.subplots(2, len(bands), figsize=(width, 7.35), squeeze=False)
    fig.subplots_adjust(
        top=0.746, bottom=0.16, left=0.078, right=0.972, hspace=0.39, wspace=0.19
    )
    title = "Query latency by strategy"
    fig.text(0.05, 0.925, title, weight="bold", fontsize=18)
    fig.text(
        0.05,
        0.877,
        "Beijing technology reads    /    12 rows per page    /    one client    /    parallelism and Redis disabled",
        color=muted,
    )
    ceiling = ceil(max(float(r["p50_ms"]) for r in rows) * 1.04 / 50) * 50
    for idx, band in enumerate(bands):
        for j, (key, label) in enumerate(queries.items()):
            ax = axes[j, idx]
            ax.set_title(
                f"{label}   /   {band:g} Mbps",
                loc="left",
                pad=10,
                fontsize=11,
                fontweight="bold",
                color=ink,
            )
            ax.set_ylim(0, ceiling)
            ax.set_xticks(rtts)
            ax.grid(axis="y", color="#dbe4e9", lw=0.7)
            ax.set_axisbelow(True)
            ax.tick_params(length=0, pad=6, labelsize=9)
            ax.spines[:].set_visible(False)
            if not idx:
                ax.set_ylabel("Median latency (ms)")
            if j:
                ax.set_xlabel("Simulated RTT (ms)", labelpad=8)
            for strategy, color in colors.items():
                selected = [
                    r
                    for r in rows
                    if r["bandwidth_mbps"] == band
                    and r["query"] == key
                    and r["strategy"] == strategy
                ]
                y = [float(r["p50_ms"]) for r in selected]
                ax.plot(
                    rtts,
                    y,
                    color=color,
                    ls="--" if strategy == "baseline" else "-",
                    lw=2,
                    marker=markers[strategy],
                    ms=5,
                    markerfacecolor="white",
                    mew=1.4,
                    label="Baseline" if strategy == "baseline" else strategy.upper(),
                )
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(
        handles,
        labels,
        loc="upper left",
        bbox_to_anchor=(0.041, 0.852),
        frameon=False,
        ncol=3,
    )
    note = "Wall time includes planner calls, SQL, data transfer and simulated delay."
    fig.text(
        0.05,
        0.036,
        f"{rows[0]['samples']} measured requests per point.   {note}",
        fontsize=9,
        color=muted,
    )
    fig.savefig(output, dpi=160, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", nargs="+", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    data = combine(args.folders)
    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out / "comparison.csv").open("w", newline="") as dest:
        writer = csv.DictWriter(dest, fieldnames=data[0])
        writer.writeheader()
        writer.writerows(data)
    chart(data, args.out / "latency.png")
