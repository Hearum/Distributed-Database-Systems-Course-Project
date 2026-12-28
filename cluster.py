"""Single-coordinator PostgreSQL routing and durable two-phase decisions."""

import fcntl
import json
import os
import subprocess
import uuid
from contextlib import contextmanager

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from dataset import HOME, ROOT

NODES = (1, 2)  # regional roles, independent of physical server numbers
DATABASE = os.getenv("READLAB_DB", "readlab")
EXTERNAL = [os.getenv(f"READLAB_DSN{i}") for i in NODES]
if any(EXTERNAL) and not all(EXTERNAL):
    raise ValueError("Set both READLAB_DSN1 and READLAB_DSN2")


def compose(*args, **options):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, **options)


def password():
    if "READLAB_PASSWORD" in os.environ:
        return os.environ["READLAB_PASSWORD"]
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith("READLAB_PASSWORD="):
            return line.split("=", 1)[1].strip()
    raise ValueError("请在 .env 中设置 READLAB_PASSWORD")


def dc(slot):
    return os.getenv(f"READLAB_DC{slot}", "local")


def connect(slot):
    if type(slot) is not int or not 1 <= slot <= 999:
        raise ValueError("节点编号应为 1 到 999 的整数")
    dsn = os.getenv(f"READLAB_DSN{slot}")
    if not dsn and (any(EXTERNAL) or slot > 5):
        raise ValueError(f"未配置 READLAB_DSN{slot}")
    kw = (
        {}
        if dsn
        else {
            "host": "127.0.0.1",
            "port": 57430 + slot,
            "user": "readlab",
            "dbname": DATABASE,
            "password": password(),
        }
    )
    return psycopg.connect(
        dsn or "",
        **kw,
        application_name="ReadLab",
        options="-c timezone=Asia/Shanghai -c search_path=readlab",
        connect_timeout=3,
        autocommit=True,
        row_factory=dict_row,
    )


def sync_dir():
    fd = os.open(HOME, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def persist(path, value):
    draft = path.with_suffix(".tmp")
    with draft.open("w") as f:
        f.write(value if isinstance(value, str) else json.dumps(value))
        f.flush()
        os.fsync(f.fileno())
    os.replace(draft, path)
    sync_dir()


def read_state(name, default):
    path = HOME / name
    return json.loads(path.read_text()) if path.exists() else default


class Cluster:
    """Index connections by logical role. The third role owns ranking after a join."""

    def __init__(self):
        self.db = {}
        self.pending = True
        self.decision = HOME / "commit"
        self.change = HOME / "changing"
        self.fault = None
        self.slots = read_state("routes", list(NODES))

    @property
    def nodes(self):
        return tuple(range(1, len(self.slots) + 1))

    @property
    def scores(self):
        return 3 if len(self.slots) == 3 else 1

    def rank(self, grain):
        return 3 if len(self.slots) == 3 else (1 if grain == "daily" else 2)

    def physical(self, slot):
        if slot not in self.db or self.db[slot].closed:
            self.db[slot] = connect(slot)
        return self.db[slot]

    def __getitem__(self, i):
        return self.physical(self.slots[i - 1])

    def close(self):
        for conn in self.db.values():
            conn.close()
        self.db.clear()

    def complete(self, change, committed):
        # All old and new participants have finished. Publish before forgetting
        # the decision: repeating publication after a process crash is harmless.
        if change:
            if committed:
                persist(HOME / "routes", change["after"])
                self.slots = change["after"]
            self.close()
            self.change.unlink()
            sync_dir()
        if self.decision.exists():
            self.decision.unlink()
            sync_dir()
        self.pending = False

    def recover(self):
        from standby import finish_promotion

        self.pending = True
        finish_promotion(self)
        self.slots = read_state("routes", list(NODES))
        choice = self.decision.read_text() if self.decision.exists() else ""
        change = read_state("changing", None)
        if change and choice and change["gid"] != choice:
            raise RuntimeError("拓扑变更与提交决定不匹配")
        for slot in change["participants"] if change else self.slots:
            rows = (
                self.physical(slot)
                .execute("""SELECT gid FROM pg_prepared_xacts
                WHERE database=current_database() AND owner=current_user
                  AND gid ~ '^readlab_[a-f0-9]{32}$'""")
                .fetchall()
            )
            for row in rows:
                self.finish(slot, row["gid"], row["gid"] == choice)
        self.complete(change, bool(choice))

    def finish(self, slot, gid, commit):
        cmd = "COMMIT PREPARED {}" if commit else "ROLLBACK PREPARED {}"
        self.physical(slot).execute(sql.SQL(cmd).format(sql.Literal(gid)))

    @contextmanager
    def transaction(self, after=None):
        if self.pending:
            self.recover()
        gid = "readlab_" + uuid.uuid4().hex
        participants = list(dict.fromkeys(self.slots + (after or [])))
        change = None
        self.pending = True
        try:
            for slot in participants:
                self.physical(slot).execute("BEGIN")
            yield
            if after:
                change = {"gid": gid, "participants": participants, "after": after}
                persist(self.change, change)
            for slot in participants:
                self.physical(slot).execute(
                    sql.SQL("PREPARE TRANSACTION {}").format(sql.Literal(gid))
                )
            if self.fault:
                self.fault("prepared")
            persist(self.decision, gid)
            for slot in participants:
                self.finish(slot, gid, True)
                if slot == participants[0] and self.fault:
                    self.fault("one_committed")
            self.complete(change, True)
        except BaseException:
            self.close()
            raise


@contextmanager
def exclusive():
    HOME.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (HOME / "coordinator.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("ReadLab 已在运行，请先关闭另一个协调器。") from None
        yield
