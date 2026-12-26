"""Two independent Postgres servers. One exclusive coordinator per data directory."""

import fcntl
import os
import subprocess
import uuid
from contextlib import contextmanager

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from dataset import HOME, ROOT

NODES = (1, 2)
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


def connect(i):
    kw = (
        {}
        if any(EXTERNAL)
        else {
            "host": "127.0.0.1",
            "port": 57430 + i,
            "user": "readlab",
            "dbname": DATABASE,
            "password": password(),
        }
    )
    return psycopg.connect(
        EXTERNAL[i - 1] or "",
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


class Cluster:
    """Single writer. A durable local decision distinguishes commit from presumed abort."""

    def __init__(self):
        self.db = {}
        self.pending = True
        self.decision = HOME / "commit"
        self.fault = None  # test-only failure injection callback

    def __getitem__(self, i):
        if i not in self.db or self.db[i].closed:
            self.db[i] = connect(i)
        return self.db[i]

    def close(self):
        for conn in self.db.values():
            conn.close()
        self.db.clear()

    def recover(self):
        self.pending = True
        choice = self.decision.read_text() if self.decision.exists() else ""
        for i in NODES:
            rows = (
                self[i]
                .execute("""SELECT gid FROM pg_prepared_xacts
                WHERE database=current_database() AND owner=current_user
                  AND gid ~ '^readlab_[a-f0-9]{32}$'""")
                .fetchall()
            )
            for row in rows:
                self.finish(i, row["gid"], row["gid"] == choice)
        if self.decision.exists():
            self.decision.unlink()
            sync_dir()
        self.pending = False

    def finish(self, i, gid, commit):
        cmd = "COMMIT PREPARED {}" if commit else "ROLLBACK PREPARED {}"
        self[i].execute(sql.SQL(cmd).format(sql.Literal(gid)))

    @contextmanager
    def transaction(self):
        if self.pending:
            self.recover()
        gid = "readlab_" + uuid.uuid4().hex
        self.pending = True
        try:
            for i in NODES:
                self[i].execute("BEGIN")
            yield
            for i in NODES:
                self[i].execute(sql.SQL("PREPARE TRANSACTION {}").format(sql.Literal(gid)))
            if self.fault:
                self.fault("prepared")
            draft = HOME / "deciding"
            with draft.open("w") as f:
                f.write(gid)
                f.flush()
                os.fsync(f.fileno())
            os.replace(draft, self.decision)
            sync_dir()
            for i in NODES:
                self.finish(i, gid, True)
                if i == 1 and self.fault:
                    self.fault("one_committed")
            self.decision.unlink()
            sync_dir()
            self.pending = False
        except BaseException:
            # Disconnect aborts ordinary transactions. Prepared branches survive.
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
