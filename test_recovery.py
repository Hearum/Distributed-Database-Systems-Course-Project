"""Coordinator journal and refusal paths. No Docker or running PostgreSQL required."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import psycopg

import app
import cluster
import demo_cluster
import docker_admin
import maintenance
import media
import placement
import runtime
import service
import standby


class Recovery(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name)
        for module in (cluster, standby, docker_admin):
            change = patch.object(module, "HOME", self.home)
            change.start()
            self.addCleanup(change.stop)
        self.db = cluster.Cluster()
        state = self.db.next_state()
        state["sites"]["5"] = "DC2"
        state["systems"] = {"1": 123, "2": 456, "5": 123}
        self.db.publish(state)
        self.pair = {
            "slot": 5,
            "identity": {"system": 123},
            "managed": True,
            "primary_id": "old",
            "standby_id": "new",
            "lsn": "0/123",
        }
        standby.failures.clear()
        standby.update(1, self.pair, "sync", "test")

    def test_monitor_timeout_is_scoped(self):
        with (
            patch.object(cluster.psycopg, "connect") as pg,
            patch.object(cluster, "password", return_value="test"),
        ):
            cluster.connect(1, monitor=True)
            self.assertIn("statement_timeout=3000", pg.call_args.kwargs["options"])
            cluster.connect(1)
            self.assertNotIn("statement_timeout", pg.call_args.kwargs["options"])

    def test_catchup_failure_is_local_and_retried(self):
        standby.update(1, self.pair, "catching", "test")
        row = {"state": "streaming", "lag": 0, "target": "", "wal_status": "reserved"}
        with (
            patch.object(standby, "check_primary", return_value=row),
            patch.object(
                standby, "restore_sync", side_effect=RuntimeError("slow replay")
            ) as restore,
            patch.object(standby, "time", return_value=100) as now,
            self.assertLogs("standby", level="WARNING"),
        ):
            self.assertEqual(standby.preflight(self.db), set())
            e = standby.pairs()["1"]
            self.assertFalse(e["eligible"])
            self.assertIn("slow replay", e["reason"])
            standby.check_pair(1, restore=True)
            self.assertEqual(restore.call_count, 1)
            now.return_value = e["retry_at"] + 1
            standby.check_pair(1, restore=True)
            self.assertEqual(restore.call_count, 2)

    def test_catchup_cannot_hide_unknown_primary(self):
        standby.update(1, self.pair, "catching", "test")
        row = {"state": "streaming", "lag": 0, "target": "", "wal_status": "reserved"}
        with (
            patch.object(
                standby, "check_primary", side_effect=[row, psycopg.OperationalError("lost")]
            ),
            patch.object(standby, "restore_sync", side_effect=RuntimeError("slow replay")),
            self.assertRaises(psycopg.OperationalError),
        ):
            standby.preflight(self.db)

    def test_resume_detaching_after_interruption(self):
        with (
            patch.object(standby, "connect", side_effect=psycopg.OperationalError("lost")),
            self.assertRaises(psycopg.OperationalError),
        ):
            standby.disarm(self.db, 1)
        self.assertEqual(standby.pairs()["1"]["state"], "detaching")
        db = MagicMock()
        db.execute.return_value.fetchone.side_effect = [
            {"r": False},
            {"synchronous_standby_names": "readlab_5"},
            None,
        ]
        with (
            patch.object(standby, "connect") as conn,
            patch.object(standby, "identity", return_value=self.pair["identity"]),
            patch.object(standby, "set_sync") as clear,
            patch.object(docker_admin, "require", return_value={"status": "exited"}),
            patch.object(docker_admin, "fence") as fence,
        ):
            conn.return_value.__enter__.return_value = db
            standby.preflight(self.db)
            standby.preflight(self.db)
            clear.assert_called_once_with(db, "")
            fence.assert_called_once_with(5, "已解除热备", stop=False)
        self.assertEqual(self.db.state["version"], 2)
        self.assertFalse(standby.pairs())

    def test_restarted_spare_never_reuses_registration_socket(self):
        original = MagicMock(closed=False)
        replacement = MagicMock(closed=False)
        with (
            patch.object(cluster, "connect", side_effect=[original, replacement]),
            patch.object(placement, "inspect", return_value={"sysid": 789}),
            patch.object(placement, "check_empty"),
        ):
            self.db.pending = False
            placement.change(self.db, "join", target=3)
            original.close.assert_called_once()
            self.assertIs(self.db[3], replacement)
            self.db.close()

    def test_empty_pair_is_optional_except_during_migration(self):
        cluster.persist(self.home / "standbys", {})
        standby.update(3, dict(self.pair, slot=4), "sync", "test")
        with (
            patch.object(
                standby, "check_primary", side_effect=psycopg.OperationalError("PG3 offline")
            ),
            patch.object(standby, "stopped", return_value=True),
            patch.object(standby, "switch", side_effect=psycopg.OperationalError("PG4 offline")),
            self.assertLogs("standby", level="WARNING"),
        ):
            self.assertEqual(standby.preflight(self.db), set())
            cluster.persist(self.home / "changing", {"participants": [2, 3]})
            with self.assertRaises(psycopg.OperationalError):
                standby.preflight(self.db, allow_offline=True)

    def test_empty_promotion_and_pending_route_versions(self):
        state = self.db.next_state()
        state["sites"].update({"3": "DC1", "4": "DC2"})
        self.db.publish(state)
        e = standby.update(3, dict(self.pair, slot=4), "sync", "test")
        replica = MagicMock()
        replica.execute.return_value.fetchone.return_value = {"r": True}
        with (
            patch.object(standby, "stopped", return_value=True),
            patch.object(standby, "check_offline"),
            patch.object(standby, "wait_replay"),
            patch.object(standby, "identity", return_value=e["identity"]),
            patch.object(docker_admin, "require"),
            patch.object(standby, "connect") as conn,
            patch.object(standby, "finish_promotion"),
        ):
            conn.return_value.__enter__.return_value = replica
            standby.switch(self.db, 3, defer_recovery=True)
            intent = cluster.read_state("promoting", None)
            self.assertEqual(intent["version"], 3)
            first = standby.remap(state, 3, 4, intent["version"])
            self.assertEqual(standby.remap(first, 3, 4, intent["version"])["version"], 3)
            (self.home / "promoting").unlink()
            self.db.state["shards"]["technology"] = 3
            after = self.db.next_state()
            after["shards"]["technology"] = 2
            cluster.persist(self.home / "changing", {"participants": [3, 2], "after": after})
            standby.switch(self.db, 3, defer_recovery=True)
            intent = cluster.read_state("promoting", None)
            self.assertEqual((intent["version"], intent["after_version"]), (4, 5))

    def test_read_only_routes_and_missing_participant(self):
        rt = runtime.Runtime(self.db, defer=True)
        self.addCleanup(rt.close)
        self.addCleanup(self.db.close)
        pg = MagicMock()
        pg.closed = False
        pg.execute.return_value.fetchall.return_value = []
        pg.execute.return_value.fetchone.return_value = {"id": 456, "replica": False}
        with (
            patch.object(standby, "preflight", return_value={1}),
            patch.object(cluster, "connect", return_value=pg),
        ):
            rt.recover()
            self.assertEqual(self.db.unavailable, {1})
            self.assertEqual(self.db.article_groups(["science"]), {2: ["science"]})
            pg.execute.return_value.__iter__.return_value = [{"uid": 82}]
            self.assertEqual(
                rt.execute("browse", {"table": "users", "region": "HongKong"})["rows"][0]["uid"], 82
            )
            with self.assertRaises(RuntimeError):
                rt.execute("browse", {"table": "users"})
            with self.assertRaises(RuntimeError):
                rt.execute("save", {})
            with self.assertRaises(RuntimeError):
                rt.manage("drop", 2)
            cluster.persist(self.home / "commit", "readlab_" + "1" * 32)
            self.db.pending = True
            with self.assertRaises(RuntimeError):
                rt.recover()
            self.assertTrue(self.db.decision.exists())
            self.assertTrue(self.db.pending)

    def test_exact_article_lookup_never_silently_drops_a_missing_id(self):
        self.db.unavailable = frozenset({2})
        query = runtime.Query(self.db)
        with patch.object(query, "select", return_value=[{"aid": 7}]) as fetch:
            self.assertEqual(set(service.details(query, [7])), {7})
            self.assertEqual(fetch.call_args.args[0], 1)
            with self.assertRaises(RuntimeError):
                service.details(query, [7, 8])

    def test_write_status_and_media(self):
        self.db.pending = False
        self.db.state["media"] = "/readlab/example"
        rt = runtime.Runtime(self.db)
        self.addCleanup(rt.close)
        rt.last_status = {"version": 1, "nodes": [{"i": 1, "online": True}]}
        handler = MagicMock()
        handler.server.runtime = rt
        handler.path = "/media/1/file.png"
        with (
            rt.gate.acquire(True),
            rt._busy("migrate"),
            patch.object(cluster, "connect", return_value=MagicMock(closed=False)),
            patch.object(media, "size", side_effect=FileNotFoundError) as size,
            self.db.transaction(),
        ):
            report = app.api(rt, "GET", "status", {})
            self.assertEqual(report["activity"], "migrate")
            self.assertTrue(report["stale"] and report["nodes"][0]["online"])
            self.assertFalse(report["pending"])
            app.Handler.do_GET(handler)
            size.assert_called_once()
            handler.send_error.assert_called_once_with(404)
        self.db.close()

    def test_refuse_old_snapshot_before_restore(self):
        (self.home / "complete").write_text("ReadLab 2\n")
        db = MagicMock()
        with self.assertRaisesRegex(ValueError, "快照版本不兼容"):
            maintenance.snapshot(db, self.home, restore=True)
        db.recover.assert_not_called()

    def test_timeout_is_not_fencing(self):
        with (
            patch.object(
                standby,
                "check_primary",
                side_effect=psycopg.OperationalError("timeout"),
            ),
            patch.object(docker_admin, "require", return_value={"status": "running"}),
        ):
            with self.assertRaises(psycopg.OperationalError):
                standby.preflight(self.db)
            with self.assertRaises(RuntimeError):
                standby.switch(self.db, 1, fenced=True)
        self.assertFalse((self.home / "promoting").exists())
        self.assertEqual(cluster.Cluster().shards["Beijing"], 1)

    def test_degrade_before_releasing_writers(self):
        disconnected = {
            "state": None,
            "sync_state": None,
            "target": "readlab_5",
            "wal_status": "reserved",
        }

        def release(db, value):
            self.assertEqual(value, "")
            self.assertFalse(standby.pairs()["1"]["eligible"])

        with (
            patch.object(standby, "check_primary", return_value=disconnected),
            patch.object(standby, "connect"),
            patch.object(standby, "set_sync", side_effect=release),
        ):
            standby.check_pair(1)
            self.assertTrue(standby.pairs()["1"]["eligible"])
            standby.check_pair(1)
            self.assertEqual(standby.pairs()["1"]["state"], "degraded")
            disconnected.update(target="", wal_status="lost")
            standby.check_pair(1)
            self.assertEqual(standby.pairs()["1"]["state"], "reseed")
        with self.assertRaises(ValueError):
            standby.switch(cluster.Cluster(), 1)
        self.assertFalse((self.home / "promoting").exists())

    def test_preflight_checks_again_without_a_background_thread(self):
        row = {
            "state": None,
            "sync_state": None,
            "target": "readlab_5",
            "wal_status": "reserved",
        }
        with (
            patch.object(standby, "check_primary", return_value=row) as probe,
            patch.object(standby, "connect"),
            patch.object(standby, "set_sync") as clear,
            patch.object(standby, "sleep"),
        ):
            standby.preflight(self.db)
            self.assertEqual(probe.call_count, 2)
            self.assertEqual(clear.call_count, 1)
            self.assertFalse(standby.pairs()["1"]["eligible"])

    def test_restart_after_promotion(self):
        intent = dict(self.pair, previous=1, planned=False)
        cluster.persist(self.home / "promoting", intent)
        after = self.db.next_state()
        after["shards"]["daily"] = 2
        cluster.persist(
            self.home / "changing",
            {"gid": "test", "after": after, "participants": [1, 2]},
        )
        replica = MagicMock()

        def execute(sql):
            row = MagicMock()
            if "pg_is_in_recovery" in sql:
                row.fetchone.return_value = {"r": False}
            elif "SHOW synchronous" in sql:
                row.fetchone.return_value = {"synchronous_standby_names": ""}
            else:
                self.fail("unexpected second promotion")
            return row

        replica.execute.side_effect = execute
        with (
            patch.object(standby, "check_offline"),
            patch.object(standby, "identity", return_value=intent["identity"]),
            patch.object(docker_admin, "require", return_value={"status": "exited"}),
            patch.object(standby, "connect") as mock_conn,
        ):
            mock_conn.return_value.__enter__.return_value = replica
            standby.finish_promotion(self.db)
            # Repeat with the published directory and an uncleared promotion journal.
            cluster.persist(self.home / "promoting", intent)
            standby.finish_promotion(self.db)
        change = cluster.read_state("changing", {})
        self.assertEqual(self.db.shards["daily"], 5)
        self.assertEqual(change["after"]["shards"]["daily"], 2)
        self.assertEqual(change["after"]["shards"]["Beijing"], 5)
        self.assertEqual(change["participants"], [5, 2])
        self.assertTrue(docker_admin.guard(1).exists())
        self.assertFalse(standby.pairs())

    def test_memory_guard_before_start(self):
        with patch(
            "demo_cluster.subprocess.check_output",
            side_effect=[str(8 * 2**30), "1GiB / 8GiB\n640MiB / 8GiB"],
        ):
            self.assertGreater(demo_cluster.memory_budget(True), 6 * 2**30)
        with (
            patch(
                "demo_cluster.subprocess.check_output",
                side_effect=[str(8 * 2**30), "4GiB / 8GiB"],
            ),
            self.assertRaises(RuntimeError),
        ):
            demo_cluster.memory_budget(True)

    def test_missing_hdfs_mapping(self):
        with (
            patch.dict(
                os.environ,
                {"READLAB_TEST": "sample", "READLAB_NN_PORT": "45678"},
                clear=True,
            ),
            self.assertRaises(ValueError),
        ):
            media.hdfs_ports()


if __name__ == "__main__":
    unittest.main()
