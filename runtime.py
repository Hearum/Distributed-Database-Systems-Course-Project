"""In-process execution, communication accounting and rolling monitoring."""

import json
import logging
import os
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from math import ceil, isfinite
from queue import LifoQueue
from threading import Condition, Lock
from time import monotonic, perf_counter, sleep, time
from uuid import uuid4

import psycopg

from cluster import Cluster, read_state
from planner_stats import REFRESH_AFTER, Catalog
from query_cache import MAX_ENTRY, NodeCache


@dataclass(frozen=True)
class Config:
    strategy: str = "rbo"
    intra: bool = False
    inter: bool = False
    redis: bool = False
    simulate: bool = False
    rtt_ms: float = 10.0
    bandwidth: float = 12_500_000
    readers: int = 4

    def __post_init__(self):
        if self.strategy not in ("baseline", "rbo", "cbo"):
            raise ValueError("Invalid query strategy")
        if not 1 <= self.readers <= 16 or not isfinite(self.rtt_ms) or self.rtt_ms < 0:
            raise ValueError("Invalid reader count or RTT")
        if not isfinite(self.bandwidth) or self.bandwidth <= 0:
            raise ValueError("Bandwidth must be positive (bytes/s)")

    def delay(self, size):
        return self.rtt_ms / 1000 + size / self.bandwidth


class Gate:
    """Bounded readers with writer preference. Only top-level requests enter."""

    def __init__(self, limit):
        self.cond = Condition()
        self.limit = limit
        self.active = self.waiting = 0
        self.writing = False

    @contextmanager
    def acquire(self, write):
        with self.cond:
            if write:
                self.waiting += 1
                try:
                    self.cond.wait_for(lambda: not self.active and not self.writing)
                    self.writing = True
                finally:
                    self.waiting -= 1
            else:
                self.cond.wait_for(
                    lambda: not self.writing and not self.waiting and self.active < self.limit
                )
                self.active += 1
        try:
            yield
        finally:
            with self.cond:
                if write:
                    self.writing = False
                else:
                    self.active -= 1
                self.cond.notify_all()


def ms(t):
    return round((perf_counter() - t) * 1000, 4)


def encode(value):
    return json.dumps(value, ensure_ascii=False, default=str, separators=(",", ":")).encode()


def summarize(items, span):
    values = sorted(x["ms"] for x in items if x["ok"])

    def percentile(p):
        return round(values[ceil(len(values) * p) - 1], 2) if values else None

    return {
        "count": len(items),
        "errors": len(items) - len(values),
        "rate": round(len(items) / span, 2),
        "p50": percentile(0.5),
        "p95": percentile(0.95),
    }


class Metrics:
    def __init__(self):
        self.lock = Lock()
        self.since = monotonic()
        self.history = deque(maxlen=10000)

    def record(self, event):
        with self.lock:
            self.history.append((monotonic(), event))

    def client_time(self, request_id, elapsed):
        if not isfinite(elapsed) or elapsed < 0:
            raise ValueError("invalid timing")
        with self.lock:
            for _, event in reversed(self.history):
                if event["id"] == request_id:
                    event.setdefault("client_ms", round(elapsed, 3))
                    break

    def snapshot(self, run_id=None, node=None):
        now = monotonic()
        span = min(60, max(1, now - self.since))
        with self.lock:
            items = [
                e
                for t, e in self.history
                if now - t <= 60
                and (not run_id or e["run_id"] == run_id)
                and (not node or any(c["node"] == node for c in e["calls"]))
            ]
        nodes = {}
        for i in (1, 2, 3):
            calls = [c for req in items for c in req["calls"] if c["node"] == i]
            totals = {
                key: round(sum(c[key] for c in calls), 3)
                for key in ("sent", "received", "sql", "delay_ms", "cache_ms", "db_ms")
            }
            for kind in ("hit", "miss", "fallback"):
                totals[kind] = sum(c["cache"] == kind for c in calls)
            nodes[i] = dict(summarize(calls, span), **totals)
        return {
            "window_s": round(span, 1),
            "requests": summarize(items, span),
            "nodes": nodes,
            "recent": items[-10:][::-1],
        }


class Agent:
    """One logical request/response. Redis and PostgreSQL stay on this side."""

    def __init__(self, i, config):
        self.i, self.config = i, config
        self.cache = NodeCache(
            i, config.redis and (i != 3 or bool(os.getenv("READLAB_REDIS_URL3")))
        )

    def select(self, query, sql, args=(), *, cut=None, catalog=None, tag="select"):
        start = perf_counter()
        call = {
            "node": self.i,
            "request_id": query.event["id"],
            "tag": tag,
            "sent": 0,
            "received": 0,
            "sql": 0,
            "cache": "off",
            "delay_ms": 0,
            "cache_ms": 0,
            "db_ms": 0,
            "ok": False,
        }
        try:
            request = encode([sql, args, query.page])
            call["sent"] = len(request)
            lookup = perf_counter()
            cached, key = self.cache.lookup(request, call)
            call["cache_ms"] = ms(lookup) if self.cache.client is not None else 0
            rows = []
            size = 2
            payload = bytearray(b"[")

            def accept(records):
                nonlocal size, key
                for pos, row in enumerate(records):
                    data = encode(row)
                    size += len(data) + bool(pos)
                    if key:
                        if size > MAX_ENTRY:
                            key = None
                            payload.clear()
                        else:
                            if pos:
                                payload.extend(b",")
                            payload.extend(data)
                    # The coordinator consumes all transmitted rows, retaining
                    # only the first k qualifying ones per ordered stream.
                    if catalog is not None:
                        article = catalog.get(row["aid"])
                        if article is None:
                            continue
                        row = dict(row, **article)
                    if cut is None or len(rows) < cut:
                        rows.append(row)

            if cached is not None:
                accept(cached)
            else:
                t = perf_counter()
                db = query.cluster[self.i]
                call["sql"] = 1
                if cut is not None:
                    with db.transaction(), db.cursor("readlab_page") as cur:
                        cur.itersize = 4096
                        cur.execute(sql, args)
                        accept(cur)
                else:
                    accept(db.execute(sql, args))
                call["db_ms"] = ms(t)
                if key:
                    payload.extend(b"]")
                    query.pending.append((self.cache, key, payload, call))
            call["received"] = size
            call["returned"] = len(rows)
            if self.config.simulate:
                delay = self.config.delay(len(request) + size)
                call["delay_ms"] = round(delay * 1000, 4)
                sleep(delay)
            call["ok"] = True
            return rows
        finally:
            call["ms"] = ms(start)
            query.event["calls"].append(call)


def write_cursor(call):
    """Observe the SQL work on one transaction branch, including COPY."""

    class Cursor(psycopg.Cursor):
        @contextmanager
        def measure(self):
            t = perf_counter()
            call["sql"] += 1
            try:
                yield
            finally:
                call["db_ms"] += ms(t)

        def execute(self, *args, **kwargs):
            with self.measure():
                return super().execute(*args, **kwargs)

        @contextmanager
        def copy(self, *args, **kwargs):
            with self.measure(), super().copy(*args, **kwargs) as stream:
                yield stream

    return Cursor


class Query:
    def __init__(self, cluster, runtime=None, event=None):
        self.cluster = cluster
        self.cfg = runtime.config if runtime else Config()
        self.agents = runtime.agents if runtime else {i: Agent(i, self.cfg) for i in cluster.nodes}
        self.pool = runtime.pool if runtime else None
        self.catalog = runtime.catalog if runtime else None
        self.event = (
            event
            if event is not None
            else {"id": uuid4().hex, "calls": [], "plan": {}, "merge_ms": 0}
        )
        self.pending = []
        self.page = None

    def select(self, i, sql, args=(), **kw):
        return self.agents[i].select(self, sql, args, **kw)

    def parallel(self, nodes, fn):
        if not self.pool or len(nodes) < 2:
            return {i: fn(i) for i in nodes}
        futures = {i: self.pool.submit(fn, i) for i in nodes}
        wait(futures.values())  # Do not return a connection while a sibling is active.
        return {i: f.result() for i, f in futures.items()}

    @contextmanager
    def write_branches(self, path, params):
        # One logical branch per participant. Internal statements share its
        # round trip. Do not retain parameters, SQL text or results in history.
        attached = []
        try:
            for i in self.cluster.nodes:
                conn = self.cluster[i]
                call = {
                    "node": i,
                    "request_id": self.event["id"],
                    "tag": path,
                    "cache": "off",
                    "sent": len(encode([path, params])),
                    "received": 0,
                    "sql": 0,
                    "cache_ms": 0,
                    "db_ms": 0,
                    "delay_ms": 0,
                    "ok": False,
                }
                attached.append((conn, conn.cursor_factory, call))
                conn.cursor_factory = write_cursor(call)
            yield
            for _, _, call in attached:
                call["ok"] = True
        finally:
            for conn, factory, call in attached:
                conn.cursor_factory = factory
                if not call["sql"]:
                    continue
                call["received"] = len(encode({"ok": call["ok"]}))
                if self.cfg.simulate:
                    delay = self.cfg.delay(call["sent"] + call["received"])
                    call["delay_ms"] = delay * 1000
                    sleep(delay)
                call["ms"] = call["db_ms"] + call["delay_ms"]
                self.event["calls"].append(call)

    def publish(self):
        for cache, key, data, call in self.pending:
            t = perf_counter()
            cache.store(key, data, call)
            elapsed = ms(t)
            call["cache_ms"] += elapsed
            call["ms"] += elapsed


class Runtime:
    def __init__(self, writer, config=Config()):
        self.writer, self.config = writer, config
        self.admin = False
        if writer.pending:
            writer.recover()
        limit = config.readers if config.inter else 1
        self.gate = Gate(limit)
        self.readers = LifoQueue()
        for _ in range(limit):
            self.readers.put(Cluster())
        self.pool = ThreadPoolExecutor(max_workers=2 * limit) if config.intra else None
        self.agents = {i: Agent(i, config) for i in writer.nodes}
        self.metrics = Metrics()
        self.catalog = None
        self.stats_changes = 0
        self.stats_ms = 0
        self._refresh_stats()

    def _refresh_stats(self):
        # Only during startup or with the exclusive writer gate held.
        if self.config.strategy != "cbo":
            return
        start = perf_counter()
        try:
            self.catalog = Catalog.collect(self.writer)
        except psycopg.Error as exc:
            # The business transaction may already have committed. Keep serving
            # correct queries via the rule-based plan until the next refresh.
            self.catalog = None
            logging.getLogger(__name__).warning(
                "CBO statistics unavailable (%s), using RBO", type(exc).__name__
            )
        self.stats_ms = ms(start)
        self.stats_changes = 0

    def invalidate(self):
        for agent in self.agents.values():
            agent.cache.invalidate()

    def reroute(self):
        # The writer gate excludes all borrowers, including parallel reads.
        limit = self.readers.qsize()
        while not self.readers.empty():
            self.readers.get().close()
        for _ in range(limit):
            self.readers.put(Cluster())
        for agent in self.agents.values():
            agent.cache.close()
        self.agents = {i: Agent(i, self.config) for i in self.writer.nodes}
        self._refresh_stats()

    def manage(self, action, slot, target=None, *, fenced=False):
        from placement import change
        from standby import arm, promote

        with self.gate.acquire(True):
            if action == "promote":
                result = promote(self.writer, slot, fenced)
            else:
                if self.writer.pending:
                    self.writer.recover()
                    self.reroute()
                if action == "arm":
                    return arm(self.writer, slot, target)
                result = change(self.writer, action, slot, target)
            self.reroute()
            return result

    def watch(self, stop):
        from standby import stopped

        while not stop.wait(0.25):
            try:
                for key, entry in read_state("standbys", {}).items():
                    if stopped(int(key), entry):
                        logging.getLogger(__name__).info(
                            "Failover %s", self.manage("promote", int(key))
                        )
            except (OSError, psycopg.Error, ValueError, RuntimeError):
                logging.getLogger(__name__).exception("Automatic promotion failed")

    def recover(self):
        if self.writer.pending:
            with self.gate.acquire(True):
                if self.writer.pending:
                    self.invalidate()
                    self.writer.recover()
                    self.reroute()

    def execute(self, path, params, *, source="web", run_id=None, phase=None, request_id=None):
        from service import dispatch

        start = perf_counter()
        write = path in ("save", "rebuild")
        event = {
            "id": request_id or uuid4().hex,
            "timestamp": time(),
            "source": source,
            "run_id": run_id,
            "phase": phase,
            "operation": path,
            "table": params.get("table"),
            "calls": [],
            "plan": {"strategy": self.config.strategy if path == "browse" else path},
            "planning_ms": 0,
            "merge_ms": 0,
            "lock_ms": 0,
            "ok": False,
        }
        try:
            while True:
                self.recover()
                with self.gate.acquire(write):
                    if self.writer.pending:
                        continue  # a failed writer won the race; retry recovery exclusively
                    event["lock_ms"] = ms(start)
                    cluster = self.writer if write else self.readers.get()
                    try:
                        if write:
                            self.invalidate()
                        query = Query(cluster, self, event)
                        with query.write_branches(path, params) if write else nullcontext():
                            result = dispatch(query, path, params)
                        if write and self.config.strategy == "cbo":
                            self.stats_changes += 1 + result.get("moved", 0)
                            if path == "rebuild" or self.stats_changes >= REFRESH_AFTER:
                                self._refresh_stats()
                                event["stats_refresh_ms"] = self.stats_ms
                        query.publish()
                        event["ok"] = True
                        return result
                    finally:
                        if not write:
                            self.readers.put(cluster)
        finally:
            event["ms"] = ms(start)
            event["delay_ms"] = round(sum(c["delay_ms"] for c in event["calls"]), 4)
            self.metrics.record(event)

    def close(self):
        if self.pool:
            self.pool.shutdown()
        while not self.readers.empty():
            self.readers.get().close()
        for agent in self.agents.values():
            agent.cache.close()
