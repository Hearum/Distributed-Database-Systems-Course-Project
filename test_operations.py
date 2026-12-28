"""Destructive acceptance tests. Only run against fresh, disposable instances."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from threading import Event, Thread
from time import perf_counter, sleep
from uuid import uuid4

import psycopg

from cluster import Cluster, exclusive, read_state
from dataset import HOME
from engine import GRAINS
from placement import change, stream
from runtime import Config, Runtime, ms
from verify import audit


def failover(c, rt, args):
    from standby import stopped

    old = c.slots[0]
    entry = read_state("standbys", {})[str(old)]
    folder = Path(os.environ[f"READLAB_PGDATA{old}"]).resolve()
    if (
        not folder.samefile(entry["directory"])
        or not folder.samefile(c[1].execute("SHOW data_directory").fetchone()["data_directory"])
        or c[1].info.host != "127.0.0.1"
    ):
        raise ValueError("Requires an isolated local primary")
    user = c[1].execute("SELECT uid,name FROM users ORDER BY uid LIMIT 1").fetchone()
    q = {"table": "users", "uid": user["uid"], "region": "Beijing"}

    def read():
        return rt.execute("browse", q)["rows"][0]["name"]

    def write(name):
        rt.execute("save", dict(q, mode="update", name=name))

    try:
        rt.manage("promote", old, fenced=True)
    except ValueError as exc:
        assert "仍可连接" in str(exc)
    else:
        raise AssertionError("Live primary was not fenced")
    marker = uuid4().hex
    write(marker)
    assert read() == marker
    stop = Event()
    monitor = Thread(target=rt.watch, args=(stop,))
    monitor.start()
    try:
        started = perf_counter()
        subprocess.run(
            ["pg_ctl", "-s", "-D", str(folder), "-m", "immediate", "-w", "stop"], check=True
        )
        stop_ms = ms(started)
        assert stopped(old, entry)
        misses = 0
        first_error = None
        while ms(started) < 30000:
            try:
                value = read()
            except psycopg.OperationalError:
                first_error = first_error or perf_counter()
                misses += 1
                sleep(0.025)
                continue
            assert value == marker and c.slots[0] == entry["slot"]
            recovered = ms(started)
            gap = ms(first_error) if first_error else None
            break
        else:
            raise AssertionError("no verified read after primary stop")
        assert not c[1].execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"]
        write(user["name"])
        assert read() == user["name"]
        return {
            "old": old,
            "new": c.slots[0],
            "uid": user["uid"],
            "shutdown": "immediate",
            "poll_ms": 25,
            "watch_ms": 250,
            "stop_ms": stop_ms,
            "failed_reads": misses,
            "from_first_error_ms": gap,
            "stop_to_verified_read_ms": recovered,
            "acknowledged_write_survived": True,
            "write_after_promotion": True,
        }
    finally:
        stop.set()
        monitor.join()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


def rank_pages(c, rt):
    date = rt.execute("dates", {})["last"]
    return [rt.execute("rank", {"grain": g, "day": str(date)})["rows"] for g in GRAINS]


def migrate(c, rt, args):
    if not args.remote or args.remote == args.target:
        raise ValueError("Provide two separate remote servers")
    initial = c.slots[1]
    expected = rank_pages(c, rt)
    user = c[2].execute("SELECT uid FROM users ORDER BY uid LIMIT 1").fetchone()
    query = {"table": "reads", "uid": user["uid"], "region": "HongKong", "size": 100}
    page = rt.execute("browse", query)
    assert page["rows"]
    events = []
    for dest in (args.target, args.remote, initial):
        t = perf_counter()
        move = rt.manage("move", c.slots[1], dest)
        move["through_gate_ms"] = ms(t)
        print("Moved", move["rows"], move["after"], move["ms"], flush=True)
        assert rank_pages(c, rt) == expected and rt.execute("browse", query) == page
        assert c[2].execute("SELECT count(*) AS n FROM reads").fetchone()["n"] == next(
            x["rows"] for x in move["copies"] if x["table"] == "reads"
        )
        events.append(move)
    assert events[0]["copies"] == events[1]["copies"] == events[2]["copies"]
    return {
        "steps": events,
        "uid": user["uid"],
        "rows_on_page": len(page["rows"]),
        "identical": True,
        "post_audit": audit(c),
    }


def inspect_ranks(c):
    return stream(c[c.scores], "scores"), [
        stream(c[c.rank(grain)], "popular_rank", f"grain='{grain}'") for grain in GRAINS
    ]


def scale(c, rt, args):
    before = inspect_ranks(c)
    pages = rank_pages(c, rt)
    log = []
    for _ in range(args.rounds):
        for op in ("join", "drop"):
            t = perf_counter()
            if op == "join":
                move = rt.manage(op, c.slots[0], args.target)
            else:
                move = rt.manage(op, args.target)
            move["through_gate_ms"] = ms(t)
            assert inspect_ranks(c) == before and rank_pages(c, rt) == pages
            assert all(
                not c[i].execute("SELECT 1 FROM popular_rank LIMIT 1").fetchone()
                for i in c.nodes
                if i not in {c.rank(g) for g in GRAINS}
            )
            if op == "join":
                assert not c[1].execute("SELECT 1 FROM scores LIMIT 1").fetchone()
                # A real update on the third branch, then restore the input.
                row = c[1].execute("SELECT id,ts FROM reads ORDER BY ts DESC LIMIT 1").fetchone()

                def update(stamp, rid=row["id"]):
                    rt.execute("save", {"table": "reads", "mode": "update", "id": rid, "ts": stamp})

                update(row["ts"] - 86400000)
                assert inspect_ranks(c)[0] != before[0]
                update(row["ts"])
                assert inspect_ranks(c) == before
            print(op, move["through_gate_ms"], flush=True)
            log.append(move)
    return {"rounds": args.rounds, "unchanged": True, "update_checked": True, "steps": log}


def crash(c, rt, args):
    log = []
    for stage, roles in (("prepared", 2), ("one_committed", 3)):
        c.close()
        proc = subprocess.run(
            [sys.executable, __file__, "child", stage, str(args.target)],
            env=dict(os.environ, READLAB_FAULT_CHILD="1"),
            check=False,
        )
        assert proc.returncode == 44
        c.pending = True
        rt.recover()
        assert len(c.nodes) == roles
        assert not (HOME / "changing").exists() and not c.decision.exists()
        for slot in set(c.slots + [args.target]):
            assert (
                not c.physical(slot)
                .execute("SELECT 1 FROM pg_prepared_xacts WHERE database=current_database()")
                .fetchone()
            )
        assert bool(
            c.physical(args.target)
            .execute("SELECT to_regnamespace('readlab') AS n")
            .fetchone()["n"]
        ) == (roles == 3)
        result = {"stage": stage, "slots": c.slots, "prepared_remaining": 0, "audit": audit(c)}
        log.append(result)
        print(stage, c.slots, flush=True)
    before = inspect_ranks(c)
    rt.execute("rebuild", {})
    assert before == inspect_ranks(c)
    check = audit(c)
    rt.manage("drop", args.target)
    return {"interruptions": log, "after_rebuild": check}


def drop_base(c, rt, args):
    log = []
    for role in (1, 2):
        initial = c.slots[role - 1]
        rt.manage("join", c.slots[0], args.target)
        move = rt.manage("drop", initial)
        assert c.slots[role - 1] == args.target
        move["audit"] = audit(c)
        log.append(move)
        rt.manage("move", args.target, initial)
    return log


def child(stage, target):
    db = Cluster()
    db.recover()

    def terminate(when):
        if when == stage:
            os._exit(44)

    db.fault = terminate
    change(db, "join", db.slots[0], target)


def user_move(c, rt, args):
    from engine import REGION

    # Choose the most active Beijing user from the actual input.
    uid = (
        c[1]
        .execute("""SELECT uid FROM reads GROUP BY uid
                        ORDER BY count(*) DESC,uid LIMIT 1""")
        .fetchone()["uid"]
    )

    def events(role):
        return list(
            c[role].execute('SELECT * FROM reads WHERE uid=%s ORDER BY id COLLATE "C"', (uid,))
        )

    rows = events(1)
    baseline = rank_pages(c, rt)
    assert rows and not events(2)
    records = []
    for round_number in range(args.rounds + 1):
        for dest in (2, 1):
            start = perf_counter()
            result = rt.execute(
                "save", {"table": "users", "mode": "update", "uid": uid, "region": REGION[dest]}
            )
            duration = ms(start)
            assert result["moved"] == len(rows)
            assert events(dest) == rows and not events(3 - dest)
            assert rank_pages(c, rt) == baseline
            records.append(
                {
                    "pair": round_number,
                    "warmup": not round_number,
                    "target": dest,
                    "ms": duration,
                    "reads": len(rows),
                }
            )
    return {"uid": uid, "events": records, "verified": True, "audit": audit(c)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "case", choices=["failover", "scale", "migrate", "crash", "drop-base", "user-move"]
    )
    parser.add_argument("--test-copy", action="store_true", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--target", type=int, default=3)
    parser.add_argument("--remote", type=int)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    if not os.getenv("READLAB_HOME") or args.out.exists() or not __debug__:
        parser.error(
            "Select an isolated READLAB_HOME and an unused output file. Keep assertions enabled."
        )
    if args.rounds < 1:
        parser.error("At least one round required")
    if not os.getenv("READLAB_DSN1") and os.getenv("READLAB_DB", "readlab") == "readlab":
        parser.error("Choose a disposable database instead of the default")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with exclusive():
        c = Cluster()
        c.recover()
        rt = Runtime(c, Config(inter=True, intra=True))
        try:
            cases = {
                "failover": failover,
                "scale": scale,
                "migrate": migrate,
                "crash": crash,
                "drop-base": drop_base,
                "user-move": user_move,
            }
            result = cases[args.case](c, rt, args)
            save(args.out, result)
            print("Saved", args.out)
        finally:
            rt.close()
            c.close()


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "child" and os.getenv("READLAB_FAULT_CHILD") == "1":
        child(sys.argv[2], int(sys.argv[3]))
    else:
        main()
