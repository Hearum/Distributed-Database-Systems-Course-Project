"""Single-coordinator PostgreSQL routing and durable two-phase decisions."""

import fcntl
import json
import os
import subprocess
import uuid
from contextlib import contextmanager
from copy import deepcopy

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from dataset import HOME, ROOT

NODES = (1, 2)  # physical slots for a fresh install
DATABASE = os.getenv("READLAB_DB", "readlab")
EXTERNAL = [os.getenv(f"READLAB_DSN{i}") for i in NODES]
if any(EXTERNAL) and not all(EXTERNAL):
    raise ValueError("Set both READLAB_DSN1 and READLAB_DSN2")


def compose(*args, **options):
    env = dict(os.environ, READLAB_HOME=str(HOME))
    for node, volume in read_state("volumes", {}).items():
        env[f"READLAB_VOLUME{node}"] = volume
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, env=env, check=True, **options)


def password():
    if "READLAB_PASSWORD" in os.environ:
        return os.environ["READLAB_PASSWORD"]
    for line in (ROOT / ".env").read_text().splitlines():
        if line.startswith("READLAB_PASSWORD="):
            return line.split("=", 1)[1].strip()
    raise ValueError("请在 .env 中设置 READLAB_PASSWORD")


def dc(slot):
    return os.getenv(f"READLAB_DC{slot}", "DC1" if slot in (1, 3, 6) else "DC2")


def connect(slot, *, monitor=False):
    if type(slot) is not int or not 1 <= slot <= 999:
        raise ValueError("节点编号应为 1 到 999 的整数")
    dsn = os.getenv(f"READLAB_DSN{slot}")
    if os.getenv("READLAB_TEST") and not os.getenv(f"READLAB_PG{slot}_PORT"):
        raise ValueError("缺少测试 PostgreSQL 端口")
    if not dsn and (any(EXTERNAL) or slot > 6):
        raise ValueError(f"未配置 READLAB_DSN{slot}")
    kw = (
        {}
        if dsn
        else {
            "host": "127.0.0.1",
            "port": int(os.getenv(f"READLAB_PG{slot}_PORT", 57430 + slot)),
            "user": "readlab",
            "dbname": DATABASE,
            "password": password(),
        }
    )
    return psycopg.connect(
        dsn or "",
        **kw,
        application_name="ReadLab",
        options="-c timezone=Asia/Shanghai -c search_path=readlab"
        + (" -c statement_timeout=3000" if monitor else ""),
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
    draft = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    with draft.open("w") as f:
        f.write(value if isinstance(value, str) else json.dumps(value))
        f.flush()
        os.fsync(f.fileno())
    os.replace(draft, path)
    if path.parent != HOME:
        fd = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    sync_dir()


def read_state(name, default):
    path = HOME / name
    return json.loads(path.read_text()) if path.exists() else default


REGIONS = ("Beijing", "HongKong")
CATEGORIES = ("science", "technology")
GRAINS = ("daily", "weekly", "monthly")


def initial(slots=NODES):
    a, b, *rank = slots
    return {
        "Beijing": a,
        "HongKong": b,
        "science1": a,
        "science2": b,
        "technology": b,
        "scores": rank[0] if rank else a,
        "daily": rank[0] if rank else a,
        "weekly": rank[0] if rank else b,
        "monthly": rank[0] if rank else b,
    }


def directory(raw):
    if isinstance(raw, dict):
        return raw
    slots = raw or list(NODES)
    return {
        "version": 0,
        "shards": initial(slots),
        "sites": {str(i): dc(i) for i in slots},
        "systems": {},
        "media": None,
    }


def validate(state):
    shards = state["shards"]
    if (
        set(shards) != set(initial())
        or shards["science1"] == shards["science2"]
        or any(str(i) not in state["sites"] for i in shards.values())
    ):
        raise ValueError("分片目录不完整、节点未注册或 science 副本冲突")


class Cluster:
    """Connections are keyed by physical slot. Each request sees one directory version."""

    def __init__(self):
        self.db = {}
        self.pending = True
        self.in_transaction = False
        self.unavailable = frozenset()
        self.decision = HOME / "commit"
        self.change = HOME / "changing"
        self.fault = None
        self.reload()

    def reload(self):
        self.state = directory(read_state("routes", None))
        validate(self.state)

    @property
    def shards(self):
        return self.state["shards"]

    @property
    def nodes(self):
        return tuple(sorted(set(self.shards.values())))

    @property
    def registered(self):
        return tuple(sorted(map(int, self.state["sites"])))

    def site(self, i):
        return self.state["sites"][str(i)]

    def next_state(self):
        after = deepcopy(self.state)
        after["version"] += 1
        return after

    def publish(self, after):
        validate(after)
        persist(HOME / "routes", after)
        self.state = after

    @property
    def read_nodes(self):
        return tuple(dict.fromkeys(self.shards[r] for r in REGIONS))

    def replicas(self, category):
        if category == "science":
            return (self.shards["science1"], self.shards["science2"])
        if category != "technology":
            raise ValueError("未知文章类别")
        return (self.shards["technology"],)

    def article_groups(self, categories=CATEGORIES):
        """Select one copy per category. Prefer one call if both are available."""
        result = {}
        for cat in sorted(categories, key=lambda k: len(self.replicas(k))):
            slots = [i for i in self.replicas(cat) if i not in self.unavailable]
            if not slots:
                raise RuntimeError(f"{cat} 暂无可用文章副本")
            chosen = next((i for i in slots if i in result), slots[0])
            result.setdefault(chosen, []).append(cat)
        return result

    def base_pair(self):
        pair = tuple(self.shards[r] for r in REGIONS)
        if self.shards != initial(pair):
            raise ValueError("装载和快照仅支持初始双库分片布局，请先迁回分片")
        return pair

    @property
    def scores(self):
        return self.shards["scores"]

    def rank(self, grain):
        if grain not in GRAINS:
            raise ValueError("未知榜单")
        return self.shards[grain]

    def physical(self, slot):
        if slot not in self.db or self.db[slot].closed:
            self.db[slot] = connect(slot)
        return self.db[slot]

    def __getitem__(self, i):
        return self.physical(i)

    def close(self):
        for conn in self.db.values():
            conn.close()
        self.db.clear()

    def complete(self, change, committed):
        # All old and new participants have finished. Publish before forgetting
        # the decision: repeating publication after a process crash is harmless.
        if change:
            if committed:
                after = change["after"]
                if isinstance(after, list):
                    persist(HOME / "routes", after)
                    self.reload()
                else:
                    self.publish(after)
                if self.fault:
                    self.fault("published")
            self.close()
            self.change.unlink()
            sync_dir()
        if self.decision.exists():
            self.decision.unlink()
            sync_dir()
        self.pending = False

    def recover(self, *, allow_offline=False, unavailable=()):
        from standby import finish_promotion

        self.pending = True
        # A stopped and restarted spare can leave a locally open, stale socket.
        self.close()
        finish_promotion(self)
        self.reload()
        choice = self.decision.read_text() if self.decision.exists() else ""
        change = read_state("changing", None)
        if change and choice and change["gid"] != choice:
            raise RuntimeError("拓扑变更与提交决定不匹配")
        # Never skip a participant while resolving a decision, migration or upgrade.
        optional = allow_offline and self.state["version"] and not (choice or change)
        missing = set(unavailable) & set(self.nodes)
        if missing and not optional:
            raise RuntimeError("事务恢复依赖的主库不可用")
        prepared = []
        for slot in change["participants"] if change else self.nodes:
            if slot in missing:
                continue
            try:
                db = self.physical(slot)
                expected = self.state["systems"].get(str(slot))
                if expected is not None:
                    check = db.execute(
                        "SELECT system_identifier AS id,pg_is_in_recovery() AS replica FROM pg_control_system()"
                    ).fetchone()
                    if check["id"] != expected or check["replica"]:
                        raise RuntimeError(f"PG{slot} 实例或角色不匹配，停止事务恢复")
                rows = db.execute("""SELECT gid FROM pg_prepared_xacts
                    WHERE database=current_database() AND owner=current_user
                      AND gid ~ '^readlab_[a-f0-9]{32}$'""").fetchall()
            except psycopg.OperationalError:
                if not optional:
                    raise
                missing.add(slot)
                continue
            prepared.extend((slot, row["gid"]) for row in rows)
        if missing and prepared:
            raise RuntimeError("仍有未决事务，等待所有业务主库恢复")
        for slot, gid in prepared:
            self.finish(slot, gid, gid == choice)
        self.unavailable = frozenset(missing)
        self.complete(change, bool(choice))
        if not self.state["version"]:
            from placement import upgrade

            upgrade(self)

    def finish(self, slot, gid, commit):
        cmd = "COMMIT PREPARED {}" if commit else "ROLLBACK PREPARED {}"
        self.physical(slot).execute(sql.SQL(cmd).format(sql.Literal(gid)))

    @contextmanager
    def transaction(self, after=None, participants=None):
        if self.pending:
            self.recover()
        if self.unavailable:
            raise RuntimeError("部分业务主库不可用，暂停写入")
        gid = "readlab_" + uuid.uuid4().hex
        participants = list(dict.fromkeys(participants or self.nodes))
        if after:
            validate(after)
            if after["version"] != self.state["version"] + 1:
                raise ValueError("分片目录已变更，请重试")
        change = None
        self.in_transaction = True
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
            if self.fault:
                self.fault("decided")
            for slot in participants:
                self.finish(slot, gid, True)
                if slot == participants[0] and self.fault:
                    self.fault("one_committed")
            if self.fault:
                self.fault("committed")
            self.complete(change, True)
        except BaseException:
            self.close()
            raise
        finally:
            self.in_transaction = False


@contextmanager
def exclusive():
    HOME.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (HOME / "coordinator.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("ReadLab 已在运行，请先关闭另一个协调器。") from None
        yield
