"""Run the regular Docker deployment, or a disposable Compose project for regression tests."""

import argparse
import json
import os
import re
import secrets
import socket
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent
TESTS = ROOT / "run" / "tests"
PORTS = [*(f"PG{i}" for i in range(1, 7)), "REDIS1", "REDIS2", "NN", "DN1", "DN2"]


def memory_budget(media, compact=False):
    """Bounded sample only. Include a short-lived basebackup and VM headroom."""
    total = int(
        subprocess.check_output(
            ["docker", "info", "--format", "{{.MemTotal}}"], text=True, timeout=15
        )
    )
    usage = subprocess.check_output(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}"], text=True, timeout=30
    )
    used = 0
    for line in usage.splitlines():
        m = re.fullmatch(r"([0-9.]+)\s*([KMGT]?)I?B", line.split("/")[0].strip().upper())
        if not m:
            raise RuntimeError("无法解析 Docker 内存使用量")
        used += float(m[1]) * 1024 ** (" KMGT".index(m[2] or " "))
    # Include a backup worker, two Redis instances and the same 576 MiB reserve.
    pg_workers = 5 if compact else 7
    required = (pg_workers * 256 + 2 * 96 + 576 + (3 * 1024 if media else 0)) * 1024**2
    if total - used < required:
        raise RuntimeError(
            f"Docker 估计剩余 {(total - used) / 2**30:.2f} GiB，隔离回归预留 {required / 2**30:.1f} GiB。请在空闲时运行或增加 Docker 内存。"
        )
    return total - used


def fixture(media=False, compact=False):
    memory_budget(media, compact)
    token = "readlabtest" + uuid4().hex[:12]
    folder = TESTS / token
    folder.mkdir(mode=0o700, parents=True)
    env = {
        "COMPOSE_PROJECT_NAME": token,
        "COMPOSE_FILE": os.pathsep.join(
            str(ROOT / file) for file in ("compose.yaml", "compose.test.yaml")
        ),
        "READLAB_TEST": token,
        "READLAB_HOME": str(folder),
        "READLAB_DATA": str(folder / "data"),
        "READLAB_PASSWORD": secrets.token_hex(32),
        "READLAB_RELATIONAL_ONLY": "0" if media else "1",
        "READLAB_COMPACT_TEST": "1" if compact else "0",
    }
    sockets = []
    try:
        for key in [*PORTS, "WEB"]:
            while True:
                s = socket.socket()
                sockets.append(s)
                s.bind(("127.0.0.1", 0))
                if s.getsockname()[1] not in {
                    59870,
                    59864,
                    59865,
                    56381,
                    56382,
                    8765,
                    *range(57431, 57437),
                }:
                    break
            env["READLAB_PORT" if key == "WEB" else f"READLAB_{key}_PORT"] = str(s.getsockname()[1])
    finally:
        for s in sockets:
            s.close()
    (folder / "guard").mkdir()
    (folder / "test.json").write_text(json.dumps(env))
    return folder


def environment(folder):
    if folder.resolve().parent != TESTS or not folder.name.startswith("readlabtest"):
        raise ValueError("拒绝访问非测试目录")
    env = json.loads((folder / "test.json").read_text())
    if (
        folder.name != env["READLAB_TEST"]
        or folder.name != env["COMPOSE_PROJECT_NAME"]
        or folder.resolve() != Path(env["READLAB_HOME"])
    ):
        raise ValueError("测试环境不匹配")
    return {
        **{k: v for k, v in os.environ.items() if not k.startswith(("READLAB_", "COMPOSE_"))},
        **env,
    }


def verify_project():
    from dataset import DATA, HOME

    expected = environment(HOME)
    if DATA != HOME / "data" or any(
        os.getenv(k) != v for k, v in expected.items() if k.startswith(("READLAB_", "COMPOSE_"))
    ):
        raise ValueError("拒绝操作非测试集群")
    return HOME.name


def cleanup():
    from cluster import compose

    project = verify_project()
    compose("--profile", "extra", "down", "--volumes", "--remove-orphans")
    # Switchover keeps previous generations. Only retire volumes owned by this test.
    names = subprocess.check_output(
        ["docker", "volume", "ls", "-q", "--filter", f"label=com.docker.compose.project={project}"],
        text=True,
    ).split()
    for name in names:
        if name.startswith(project + "_pg"):
            subprocess.run(["docker", "volume", "rm", name], check=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--check", action="store_true")
    group = p.add_mutually_exclusive_group()
    group.add_argument("--media", action="store_true", help="隔离测试同时验证 HDFS")
    group.add_argument(
        "--compact", action="store_true", help="隔离测试只启动 PG1、PG2、PG3、PG5 和两个 Redis"
    )
    args = p.parse_args()
    if (args.media or args.compact) and not args.check:
        p.error("--media 和 --compact 仅用于 --check")
    if args.check:
        folder = fixture(args.media, args.compact)
        print("隔离测试目录", folder, flush=True)
        env = environment(folder)
        try:
            subprocess.run([sys.executable, "test_operations.py"], cwd=ROOT, env=env, check=True)
        finally:
            subprocess.run(
                [sys.executable, "-c", "from demo_cluster import cleanup; cleanup()"],
                cwd=ROOT,
                env=env,
                check=True,
            )
    else:
        subprocess.run(["./launch.sh", "start", "--extras"], cwd=ROOT, check=True)
        os.execv(str(ROOT / "launch.sh"), ["launch.sh", "serve", "--admin", "--open"])


if __name__ == "__main__":
    main()
