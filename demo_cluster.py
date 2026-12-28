"""Disposable PostgreSQL lab with physical streaming replication (no Docker or HDFS)."""

import argparse
import os
import secrets
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from time import monotonic, sleep

ROOT = Path(__file__).resolve().parent


def main():
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--data", type=Path, help="只读的原版生成器输出，省略则使用小样例")
    args.add_argument("--check", type=Path, help="在全新目录中保存故障切换、扩缩容和恢复实测日志")
    args.add_argument("--base-port", type=int, default=58430)
    args.add_argument("--web-port", type=int, default=8766)
    opt = args.parse_args()
    if not shutil.which("pg_ctl"):
        try:
            from pgserver._commands import POSTGRES_BIN_PATH
        except ImportError:
            args.error("请把 PostgreSQL 16 的 bin 加入 PATH，或在虚拟环境安装 pgserver==0.1.4")
        os.environ["PATH"] = str(POSTGRES_BIN_PATH) + os.pathsep + os.environ["PATH"]
    if opt.check:
        opt.check = opt.check.resolve()
        opt.check.mkdir(parents=True, exist_ok=False)
    base = Path.home() / "tmp"
    base.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="readlab-lab-", dir=base) as directory:
        root = Path(directory)
        env = {k: v for k, v in os.environ.items() if not k.startswith(("PG", "READLAB_"))}
        env.update(
            READLAB_HOME=str(root),
            READLAB_DATA=str(opt.data.resolve() if opt.data else root / "data"),
            PGPASSWORD=secrets.token_hex(24),
            READLAB_PORT=str(opt.web_port),
            READLAB_DB="postgres",
            READLAB_RELATIONAL_ONLY="1",
            READLAB_PGDATA1=str(root / "pg1"),
            TMPDIR=str(root),
            PYTHONDONTWRITEBYTECODE="1",
        )
        key = root / "pw"
        key.write_text(env["PGPASSWORD"])
        for i in range(1, 6):
            env[f"READLAB_DSN{i}"] = (
                f"host=127.0.0.1 port={opt.base_port + i} user=readlab dbname=postgres"
            )
            env[f"READLAB_DC{i}"] = "A" if i in (1, 3, 5) else "B"

        def run(*cmd, **kwargs):
            subprocess.run(cmd, env=env, cwd=ROOT, check=True, **kwargs)

        def python(*cmd):
            run(sys.executable, "-B", *cmd)

        def sql(statement):
            run(
                "psql",
                env["READLAB_DSN1"],
                "-X",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                statement,
                stdout=subprocess.DEVNULL,
            )

        def start(i):
            pg = root / f"pg{i}"
            with (pg / "postgresql.conf").open("a") as f:
                f.write(f"""\nlisten_addresses='127.0.0.1'
port={opt.base_port + i}
unix_socket_directories=''
max_prepared_transactions=16
synchronous_standby_names=''
""")
            run("pg_ctl", "-s", "-D", pg, "-l", root / f"log{i}", "-w", "start")

        try:
            for i in range(1, 5):
                run(
                    "initdb",
                    "-D",
                    root / f"pg{i}",
                    "-U",
                    "readlab",
                    "--locale=C",
                    "-E",
                    "UTF8",
                    "-A",
                    "scram-sha-256",
                    "--pwfile",
                    key,
                    stdout=subprocess.DEVNULL,
                )
                start(i)
            if not opt.data:
                python("sample.py")
            python(
                "-c",
                "from cluster import Cluster,exclusive; from engine import load\n"
                "with exclusive(): load(Cluster(),'/readlab/relational-only')",
            )
            env["PGAPPNAME"] = "readlab_5"
            run(
                "pg_basebackup",
                "-h",
                "127.0.0.1",
                "-p",
                str(opt.base_port + 1),
                "-U",
                "readlab",
                "-D",
                root / "pg5",
                "-R",
                "-X",
                "stream",
                "--checkpoint=fast",
            )
            start(5)
            sql("ALTER SYSTEM SET synchronous_standby_names='readlab_5'")
            sql("SELECT pg_reload_conf()")
            deadline = monotonic() + 15
            while True:
                sync = subprocess.check_output(
                    [
                        "psql",
                        env["READLAB_DSN1"],
                        "-XAtc",
                        "SELECT sync_state FROM pg_stat_replication WHERE application_name='readlab_5'",
                    ],
                    env=env,
                    text=True,
                ).strip()
                if sync == "sync":
                    break
                if monotonic() > deadline:
                    raise RuntimeError("备库未就绪")
                sleep(0.2)
            python("app.py", "arm", "--slot", "1", "--target", "5")
            if opt.check:
                for case in ("failover", "scale", "crash", "drop-base"):
                    python(
                        "test_operations.py",
                        case,
                        "--test-copy",
                        "--out",
                        opt.check / (case + ".json"),
                    )
            else:
                print(
                    f"监控 http://127.0.0.1:{opt.web_port}/monitor  ·  仅演示关系库，退出后自动清理。"
                )
                print(
                    "可在另一终端停止本次演示的主库：",
                    shlex.join(
                        [shutil.which("pg_ctl"), "-D", str(root / "pg1"), "-m", "immediate", "stop"]
                    ),
                    flush=True,
                )
                python("app.py", "serve", "--admin", "--watch")
        except KeyboardInterrupt:
            pass
        finally:
            for pg in root.glob("pg[1-5]"):
                if (pg / "postmaster.pid").exists():
                    run("pg_ctl", "-s", "-D", pg, "-m", "immediate", "-w", "stop")


if __name__ == "__main__":
    main()
