"""Docker lifecycle for the configured Compose project. Never reuse a retired PG volume."""

import json
import logging
import os
import secrets
import subprocess
from pathlib import Path
from time import monotonic, sleep

from psycopg import sql

from cluster import Cluster, compose, connect, persist, read_state, sync_dir
from dataset import HOME

log = logging.getLogger(__name__)


def project():
    return os.getenv("COMPOSE_PROJECT_NAME", "readlab")


def managed(i):
    return 1 <= i <= 6 and not os.getenv(f"READLAB_DSN{i}")


def container(i):
    service = f"pg{i}"
    cid = compose(
        "ps", "-a", "-q", service, capture_output=True, text=True, timeout=10
    ).stdout.strip()
    if not cid:
        return None
    # Do not return or store container environment variables.
    fmt = "[{{json .Id}},{{json .Config.Labels}},{{json .State.Status}},{{json .Mounts}},{{json .HostConfig.RestartPolicy.Name}},{{json .Config.Hostname}}]"
    info = subprocess.check_output(["docker", "inspect", "-f", fmt, cid], text=True, timeout=10)
    ident, labels, status, mounts, restart, hostname = json.loads(info)
    guard = next((m for m in mounts if m["Destination"] == "/guard"), None)
    volume = next((m for m in mounts if m["Destination"] == "/var/lib/postgresql/data"), None)
    expected = read_state("volumes", {}).get(str(i), f"{project()}_{service}")
    if (
        labels.get("com.docker.compose.project") != project()
        or labels.get("com.docker.compose.service") != service
        or hostname != service
        or restart not in ("", "no")
        or not guard
        or guard["RW"]
        or not Path(guard["Source"]).as_posix().endswith(str(HOME / "guard"))
        or not volume
        or volume.get("Name") != expected
    ):
        raise RuntimeError(f"{service} 容器、隔离目录或数据卷不匹配")
    return {"id": ident, "status": status, "volume": expected}


def require(i, expected=None):
    info = container(i)
    if not info or (expected and info["id"] != expected):
        raise RuntimeError(f"PG{i} 容器不存在或身份已改变")
    return info


def guard(i):
    return HOME / "guard" / f"pg{i}"


def fence(i, reason, stop=False):
    (HOME / "guard").mkdir(exist_ok=True)
    persist(guard(i), reason)
    fences = read_state("fenced", {})
    fences[str(i)] = reason
    persist(HOME / "fenced", fences)
    if stop:
        compose("stop", "-t", "15", f"pg{i}", timeout=40)


def release(i):
    fences = read_state("fenced", {})
    fences.pop(str(i), None)
    persist(HOME / "fenced", fences)
    guard(i).unlink(missing_ok=True)
    sync_dir()


def up(*services):
    (HOME / "guard").mkdir(exist_ok=True)
    if services:
        compose("up", "-d", "--wait", "--wait-timeout", "210", *services)


def resources(c, entries):
    """Monitoring only. Missing Docker access must not hide SQL/replication status."""
    result = {}
    errors = (OSError, subprocess.SubprocessError, ValueError)
    try:
        lines = compose(
            "ps",
            "--all",
            "--no-trunc",
            "--format",
            "{{.Service}} {{.State}} {{.ID}}",
            capture_output=True,
            text=True,
            timeout=3,
        ).stdout.splitlines()
    except errors:
        return result
    for line in lines:
        parts = line.split()
        if len(parts) != 3 or not parts[0].startswith("pg") or not parts[0][2:].isdecimal():
            continue
        service, state, cid = parts
        i = int(service[2:])
        if i not in c.registered or not managed(i):
            continue
        result[i] = {"container": state}
        entry = entries.get(str(i), {})
        if state == "running" and cid == entry.get("primary_id"):
            try:
                row = subprocess.check_output(
                    ["docker", "exec", cid, "df", "-Pk", "/var/lib/postgresql/data"],
                    text=True,
                    timeout=2,
                    stderr=subprocess.DEVNULL,
                ).splitlines()[-1]
                result[i]["disk_available"] = int(row.split()[3]) * 1024
            except (*errors, IndexError):
                pass
    return result


def start(no_ha=False, extras=False):
    from standby import (
        PROBE_ERRORS,
        bind,
        check_pair,
        check_primary,
        preflight,
        protection,
    )

    c = Cluster()
    pairs = read_state("standbys", {})
    if no_ha and (pairs or read_state("promoting", None)):
        raise ValueError("请先完成切换并解除已有主备关系")
    slots = set(c.registered) | set(read_state("changing", {}).get("participants", []))
    # A restart must not create fresh empty databases in place of retained volumes.
    if c.state["version"]:
        for i in slots:
            if managed(i) and i in c.nodes and not guard(i).exists():
                expected = read_state("volumes", {}).get(str(i), f"{project()}_pg{i}")
                if (
                    subprocess.run(
                        [
                            "docker",
                            "volume",
                            "inspect",
                            "--format",
                            "{{.Name}}",
                            expected,
                        ],
                        capture_output=True,
                        check=False,
                        timeout=10,
                    ).returncode
                    != 0
                ):
                    raise RuntimeError(f"PG{i} 已登记的数据卷缺失，请先核查")
    if extras:
        slots.update((3, 4))
    slots.update(e["slot"] for e in pairs.values())
    pending_switch = read_state("promoting", {})
    if pending_switch:
        slots.discard(pending_switch["previous"])
        slots.add(pending_switch["slot"])
    required = set(c.nodes) | set(read_state("changing", {}).get("participants", []))
    if pending_switch:
        required.add(pending_switch["slot"])
    # Explicitly requested new instances should report provisioning errors.
    if extras:
        required.update({3, 4} - set(c.registered))
    enabled = {i for i in slots if managed(i) and not guard(i).exists()}
    services = [f"pg{i}" for i in sorted(enabled & required)]
    services += ["redis1", "redis2"]
    if os.getenv("READLAB_RELATIONAL_ONLY") != "1":
        services += ["namenode", "datanode1", "datanode2"]
    up(*services)
    for i in sorted(enabled - required):
        try:
            up(f"pg{i}")
        except subprocess.SubprocessError as exc:
            log.warning("PG%d 启动失败，将按当前业务分片检查可用性 %s", i, exc)
    try:
        with protection(c):
            preflight(c)
            c.recover()
            if no_ha:
                for i in c.nodes:
                    if (
                        c[i]
                        .execute("SHOW synchronous_standby_names")
                        .fetchone()["synchronous_standby_names"]
                    ):
                        raise RuntimeError("仍存在同步等待配置，请先解除热备")
            if not no_ha and not read_state("ha_initialized", False):
                for src, dst in [(1, 5), (2, 6)]:
                    pairs = read_state("standbys", {})
                    if str(src) in pairs or src not in c.nodes or dst in c.registered:
                        continue
                    if guard(src).exists() or guard(dst).exists():
                        continue
                    if container(dst) is not None:
                        raise ValueError(f"PG{dst} 已存在，请先核验原实例或显式设置热备")
                    bind(c, src, dst, initial=True)
                persist(HOME / "ha_initialized", True)
            for key, entry in read_state("standbys", {}).items():
                try:
                    if entry.get("managed"):
                        require(int(key), entry["primary_id"])
                        require(entry["slot"], entry["standby_id"])
                    check_primary(int(key), entry)
                except PROBE_ERRORS:
                    if int(key) in c.nodes:
                        raise
                    log.warning("PG%s 暂无业务分片，启动时未能验证主备状态", key)
            # pg_isready can succeed before WAL streaming has restarted. Wait briefly
            # for healthy replicas, without withholding service from degraded pairs.
            deadline = monotonic() + 12
            while monotonic() < deadline:
                pending = []
                for key, entry in read_state("standbys", {}).items():
                    if (
                        int(key) in c.nodes
                        and entry.get("managed")
                        and entry.get("state") not in ("detaching", "reseed")
                    ):
                        check_pair(int(key), restore=True)
                        if not read_state("standbys", {}).get(key, {}).get("eligible"):
                            pending.append(key)
                if not pending:
                    break
                sleep(0.4)
    finally:
        c.close()


def seed(source, target, initial=False, reset=False):
    """Allocate a new generation on rebuild. A failed copy is never a startable primary."""
    src, dst = f"pg{source}", f"pg{target}"
    if not initial:
        if not guard(target).exists() or read_state("fenced", {}).get(str(target)) != "正在初始化":
            require(target)
        fence(target, "正在初始化", stop=True)
        volumes = read_state("volumes", {})
        volumes[str(target)] = f"{project()}_{dst}_{secrets.token_hex(6)}"
        persist(HOME / "volumes", volumes)
    else:
        fence(target, "正在初始化")
    if not reset:
        require(source)
        secret = secrets.token_hex(32)
        with connect(source) as db:
            db.execute("SET synchronous_commit=local")
            if not db.execute("SELECT 1 FROM pg_roles WHERE rolname='readlab_repl'").fetchone():
                db.execute("CREATE ROLE readlab_repl REPLICATION LOGIN")
            db.execute(sql.SQL("ALTER ROLE readlab_repl PASSWORD {}").format(sql.Literal(secret)))
            name = f"readlab_{target}"
            if db.execute(
                "SELECT 1 FROM pg_replication_slots WHERE slot_name=%s AND NOT active",
                (name,),
            ).fetchone():
                db.execute("SELECT pg_drop_replication_slot(%s)", (name,))
            db.execute("SELECT pg_create_physical_replication_slot(%s,true)", (name,))
        compose(
            "exec",
            "-T",
            src,
            "sh",
            "-ec",
            """
            rule='host replication readlab_repl all scram-sha-256'
            grep -Fqx "$rule" "$PGDATA/pg_hba.conf" || echo "$rule" >> "$PGDATA/pg_hba.conf"
        """,
        )
        with connect(source) as db:
            db.execute("SELECT pg_reload_conf()")
        # Only use a blank volume. The password is sent on stdin, outside argv.
        script = """
            test -z "$(ls -A "$PGDATA")" || { echo 'PGDATA is not empty' >&2; exit 1; }
            read -r PGPASSWORD
            export PGPASSWORD
            chown postgres:postgres "$PGDATA"
            chmod 700 "$PGDATA"
            gosu postgres pg_basebackup --checkpoint=fast -D "$PGDATA" -R -X stream -S "$2" -d "host=$1 user=readlab_repl application_name=$2"
            printf "\\nsynchronous_standby_names = ''\\nprimary_conninfo = 'host=%s user=readlab_repl application_name=%s password=%s'\\n" "$1" "$2" "$PGPASSWORD" >> "$PGDATA/postgresql.auto.conf"
        """
        compose(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "sh",
            dst,
            "-ec",
            script,
            "--",
            src,
            name,
            input=(secret + "\n").encode(),
            timeout=600,
        )
    # Match the mounted data generation even if someone later uses Compose directly.
    generation = read_state("volumes", {}).get(str(target))
    if generation:
        persist(guard(target).with_suffix(".generation"), generation)
    # Replace the stopped container before lifting its startup fence.
    compose("create", "--force-recreate", dst)
    require(target)
    release(target)
    up(dst)
