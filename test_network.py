"""Network sweeps, dynamic planning and CSV checks without running services."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

import bench_rtt
import cluster
import planner
import plot_rtt
from bench_parallel import write_csv
from planner_stats import Articles, Catalog, Frequencies, ReadStats
from runtime import Config, Query
from test_queries import check_plan


class NetworkTests(unittest.TestCase):
    def test_uniform_and_dc_effective_settings(self):
        uniform = bench_rtt.parse_args(["--rtt", "0", "25", "--bandwidth", "4000"])
        dc = bench_rtt.parse_args(
            [
                "--mode",
                "dc",
                "--coordinator-dc",
                "DC2",
                "--local-rtt-ms",
                "1",
                "--local-bandwidth",
                "6000",
                "--remote-rtt-ms",
                "0",
                "25",
                "--remote-bandwidth",
                "4000",
            ]
        )
        for opt in (uniform, dc):
            configs = bench_rtt.configurations(opt)
            self.assertEqual(len(configs), 6)
            for (rtt, _), cfg in configs.items():
                report = bench_rtt.network_fields(cfg)
                for site in ("DC1", "DC2"):
                    actual = cfg.network(site)
                    for key in ("rtt_ms", "bandwidth"):
                        self.assertEqual(actual[key], report[actual["link"] + "_" + key])
                    local = opt.mode == "dc" and site == "DC2"
                    self.assertEqual(actual["rtt_ms"], 1 if local else rtt)
                    self.assertEqual(actual["bandwidth"], 6000 if local else 4000)

    def test_shadowed_parameters_rejected(self):
        for argv in (
            ["--rtt", "0", "10", "--remote-rtt-ms", "5"],
            ["--bandwidth", "100", "--remote-bandwidth", "200"],
            ["--mode", "uniform", "--local-rtt-ms", "5"],
        ):
            with (
                self.subTest(argv=argv),
                redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                bench_rtt.parse_args(argv)

    def test_plot_rejects_changed_location(self):
        with tempfile.TemporaryDirectory() as folder:
            paths = []
            for bw in ("8000", "16000"):
                p = Path(folder) / bw
                p.mkdir()
                paths.append(p)
                opts = bench_rtt.parse_args(["--mode", "dc", "--rtt", "5", "--bandwidth", bw])
                configs = list(bench_rtt.configurations(opts).values())
                meta = {
                    "run_id": bw,
                    "directory": cluster.initial(),
                    "sites": {"1": "DC1", "2": "DC2", "3": "DC1"},
                    "configs": [asdict(cfg) for cfg in configs],
                    "queries": {"user": {}},
                    "nodes": {},
                    "source_sha256": {},
                    "samples": 1,
                    "mode": "dc",
                }
                (p / "config.json").write_text(json.dumps(meta))
                write_csv(
                    p / "summary.csv",
                    [
                        dict(
                            run_id=bw,
                            query="user",
                            strategy=cfg.strategy,
                            samples=1,
                            **bench_rtt.network_fields(cfg),
                        )
                        for cfg in configs
                    ],
                )
            self.assertEqual(len(plot_rtt.combine(paths)), 6)
            for field, key, value in (("directory", "technology", 3), ("sites", "2", "DC1")):
                changed = {**meta, field: {**meta[field], key: value}}
                (p / "config.json").write_text(json.dumps(changed))
                with self.assertRaises(ValueError):
                    plot_rtt.combine(paths)

    def test_cbo_candidates_follow_actual_read_nodes(self):
        freq = Frequencies(4, {1: 20}, 5)
        stats = ReadStats(40, 120, freq, freq, 0, 1, (40,))
        articles = Articles(5, 330, 15)
        catalog = Catalog(
            dict.fromkeys(cluster.REGIONS, stats),
            {"science": articles, "technology": articles, "all": Articles(10, 660, 30)},
        )
        params = {"table": "reads", "category": "technology"}
        for beijing, hongkong, tech, count in (
            (1, 2, 2, 2),
            (1, 2, 3, 4),
            (5, 2, 3, 4),
            (3, 3, 2, 2),
            (3, 3, 3, 0),
        ):
            with (
                self.subTest(nodes=(beijing, hongkong, tech)),
                patch.object(cluster, "read_state", return_value=None),
            ):
                db = cluster.Cluster()
                db.state["sites"].update({"3": "DC1", "5": "DC2"})
                db.shards.update(Beijing=beijing, HongKong=hongkong, technology=tech)
                q = Query(db)
                q.cfg = Config(strategy="cbo")
                q.catalog = catalog

                def select(i, *args, tag, query=q, **kwargs):
                    query.event["calls"].append({"node": i, "tag": tag})
                    return []

                with patch.object(q, "select", side_effect=select):
                    planner.browse(q, params)
                self.assertEqual(len(q.event["plan"].get("estimated_ms", {})), count)
                check_plan(db, params, q.event)


if __name__ == "__main__":
    unittest.main()
