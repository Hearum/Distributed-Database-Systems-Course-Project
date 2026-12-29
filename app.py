"""ReadLab command-line interface and loopback-only HTTP server."""

import argparse
import json
import mimetypes
import os
import re
import subprocess
import time
import webbrowser
from copy import deepcopy
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from urllib.parse import parse_qsl, unquote, urlsplit
from uuid import uuid4

import psycopg

import media
import standby
from cluster import EXTERNAL, Cluster, compose, exclusive
from dataset import ROOT, require_inputs
from engine import load, rebuild
from runtime import Config, Runtime
from service import media_root, status

PORT = int(os.getenv("READLAB_PORT", "8765"))
URL = f"http://127.0.0.1:{PORT}"


def api(runtime, method, path, q):
    if method == "POST" and path == "timing":
        runtime.metrics.client_time(q["id"], float(q["elapsed"]))
        return {"ok": True}
    if method == "POST" and path == "topology" and runtime.admin:
        if runtime.blocked or runtime.writer.unavailable:
            raise RuntimeError("当前只允许监控或只读查询")
        if q["action"] not in (
            "join",
            "drop",
            "move",
            "migrate",
            "arm",
            "disarm",
            "switchover",
            "reset-empty",
        ):
            raise ValueError("此操作需在终端执行")
        if type(q.get("version")) is not int:
            raise ValueError("请刷新节点目录")
        options = {
            k: q[k]
            for k in ("units", "version", "site", "standby", "with_standby", "reseed")
            if k in q
        }
        return runtime.manage(q["action"], q.get("slot"), q.get("target"), **options)
    if method == "GET" and path == "status":
        t = time.perf_counter()
        db = Cluster()
        try:
            with runtime.gate.sample() as ready:
                db.reload()
                pending = runtime.recovering
                stale = pending or not ready or runtime.writer.in_transaction
                if not stale:
                    result = status(db)
                    runtime.last_status = deepcopy(result)
                elif runtime.last_status and runtime.last_status["version"] == db.state["version"]:
                    result = deepcopy(runtime.last_status)
                else:
                    result = status(db, offline=True)
            result.update(
                admin=runtime.admin,
                pending=pending,
                stale=stale,
                activity=runtime.activity or ("save" if runtime.writer.in_transaction else None),
                unavailable=sorted(runtime.writer.unavailable),
                blocked=runtime.blocked,
                config=asdict(runtime.config),
            )
            for row in result["nodes"]:
                agent = runtime.agents.get(row["i"])
                row["redis"] = (
                    agent.cache.status() if agent else {"enabled": False, "online": False}
                )
            result["metrics"] = runtime.metrics.snapshot(
                q.get("run_id"), int(q["node"]) if q.get("node") else None
            )
            result["sampling_ms"] = round((time.perf_counter() - t) * 1000, 2)
            return result
        finally:
            db.close()
    if runtime.blocked or (runtime.writer.pending and not runtime.writer.state["media"]):
        raise RuntimeError("正在恢复，请查看监控页")
    if not runtime.writer.state["media"]:
        raise ValueError("请先装载数据")
    if (method == "GET" and path in ("dates", "browse", "rank", "article")) or (
        method == "POST" and path in ("save", "rebuild")
    ):
        request_id = uuid4().hex
        result = runtime.execute(path, q, request_id=request_id)
        result["request_id"] = request_id
        # The public interface exposes data, not routing or experimental settings.
        for key in ("remote", "nodes", "source", "before_dc", "after_dc", "cross_dc"):
            result.pop(key, None)
        for row in result.get("rows", ()):
            row.pop("source", None)
        return result
    raise ValueError("Unknown endpoint")


class Handler(BaseHTTPRequestHandler):
    def validate(self):
        if self.headers.get("Host") not in (f"127.0.0.1:{PORT}", f"localhost:{PORT}"):
            self.send_error(403)
            return False
        return True

    def reply(self, result, code=200):
        raw = json.dumps(result, ensure_ascii=False, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def query(self, name, params):
        try:
            start = time.perf_counter()
            result = api(self.server.runtime, self.command, name, params)
            result["ms"] = round((time.perf_counter() - start) * 1000, 2)
            self.reply(result)
        except (
            KeyError,
            ValueError,
            TypeError,
            AttributeError,
            OverflowError,
            psycopg.IntegrityError,
        ) as exc:
            self.reply({"error": str(exc).splitlines()[0] or "参数错误"}, 400)
        except (
            psycopg.Error,
            OSError,
            RuntimeError,
            subprocess.SubprocessError,
        ) as exc:
            print(type(exc).__name__, exc, flush=True)
            self.reply(
                {"error": "请求未完成，请检查节点状态和终端日志。写入失败时请先查询提交结果。"},
                503,
            )

    def do_POST(self):
        if not self.validate():
            return
        if (
            self.headers.get("Origin") not in (None, URL, f"http://localhost:{PORT}")
            or self.headers.get_content_type() != "application/json"
        ):
            return self.send_error(403)
        try:
            n = int(self.headers.get("Content-Length", "0"))
            if not 0 < n <= 65536:
                raise ValueError()
            obj = json.loads(self.rfile.read(n))
            if not isinstance(obj, dict):
                return self.send_error(400)
        except ValueError:
            return self.send_error(400)
        self.query(urlsplit(self.path).path.removeprefix("/api/"), obj)

    def do_GET(self):
        if not self.validate():
            return
        u = urlsplit(self.path)
        if u.path.startswith("/api/"):
            return self.query(u.path[5:], dict(parse_qsl(u.query)))
        if u.path in (
            "/",
            "/monitor",
            "/monitor.js",
            "/app.js",
            "/style.css",
            "/mark.svg",
        ):
            static = {"/": "index.html", "/monitor": "monitor.html"}.get(u.path, u.path[1:])
            path = ROOT / "web" / static
            length = path.stat().st_size
            mime = mimetypes.guess_type(str(path))[0]
            remote = False
        elif m := re.fullmatch(r"/(media|preview)/(\d{1,10})/([^/]+)", u.path):
            preview = m[1] == "preview"
            name = unquote(m[3])
            if chr(0) in name:
                return self.send_error(404)
            if not re.fullmatch(r"[^/\\]+\.(?:jpe?g|png|flv|txt|mp4|webp)", name, re.IGNORECASE):
                return self.send_error(404)
            writer = self.server.runtime.writer
            if not writer.state["media"] or (writer.pending and not writer.in_transaction):
                return self.send_error(503)
            path = media.remote_name(
                media_root(writer), m[2], name + ".mp4" if preview else name, preview
            )
            mime = "video/mp4" if preview else mimetypes.guess_type(name)[0]
            remote = True
            try:
                length = media.size(path)
            except FileNotFoundError:
                return self.send_error(404)
            except OSError:
                return self.send_error(503)
        else:
            return self.send_error(404)
        lo, hi = 0, length - 1
        partial = self.headers.get("Range")
        if partial:
            if len(partial) > 80:
                return self.send_error(416)
            match = re.fullmatch(r"bytes=(\d*)-(\d*)", partial)
            if match and match[1]:
                lo, hi = int(match[1]), min(hi, int(match[2] or hi))
            elif match and match[2]:
                lo = max(0, length - int(match[2]))
            else:
                lo = length
            if lo > hi:
                self.send_response(416)
                self.send_header("Content-Range", f"bytes */{length}")
                self.end_headers()
                return
        count = hi - lo + 1
        try:
            resource = media.read(path, lo, count) if remote else path.open("rb")
        except FileNotFoundError:
            return self.send_error(404)
        except OSError:
            return self.send_error(503)
        with resource:
            self.send_response(206 if partial else 200)
            self.send_header("Accept-Ranges", "bytes")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'self'; frame-ancestors 'none'; object-src 'none'",
            )
            self.send_header("X-Content-Type-Options", "nosniff")
            if partial:
                self.send_header("Content-Range", f"bytes {lo}-{hi}/{length}")
            self.send_header("Content-Type", mime or "application/octet-stream")
            self.send_header("Content-Length", str(count))
            self.end_headers()
            try:
                if remote:
                    for chunk in resource.iter_content(256 * 1024):
                        self.wfile.write(chunk)
                else:
                    resource.seek(lo)
                    self.wfile.write(resource.read(count))
            except (ConnectionResetError, BrokenPipeError):
                pass


def serve(runtime, open_page=False, watch=False):
    with ThreadingHTTPServer(("127.0.0.1", PORT), Handler) as server:
        server.daemon_threads = False
        server.runtime = runtime
        print(f"ReadLab   {URL}   监控 {URL}/monitor   Ctrl+C 关闭", flush=True)
        if open_page:
            webbrowser.open(URL)
        stop = Event()
        if watch:
            monitor = Thread(target=runtime.watch, args=(stop,), daemon=True)
            monitor.start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            if watch:
                stop.set()
                monitor.join()


def main():
    args = argparse.ArgumentParser()
    args.add_argument(
        "action",
        nargs="?",
        default="serve",
        choices=[
            "serve",
            "start",
            "stop",
            "upload",
            "load",
            "rebuild",
            "verify",
            "verify-media",
            "bench",
            "snapshot",
            "restore",
            "status",
            "join",
            "drop",
            "move",
            "migrate",
            "switchover",
            "reset-empty",
            "arm",
            "promote",
            "disarm",
        ],
    )
    args.add_argument("directory", nargs="?")
    args.add_argument("--slot", type=int, help="物理节点编号")
    args.add_argument("--target", type=int, help="空实例或备库编号")
    args.add_argument(
        "--fenced", action="store_true", help="管理员已隔离旧主，确保不会重新接收写入"
    )
    args.add_argument("--admin", action="store_true", help="在本机监控页开启扩缩容与迁移")
    args.add_argument("--watch", action="store_true", help="兼容旧命令，受管主备默认开启故障监视")
    args.add_argument("--units", nargs="+", help="要迁移的分片名称")
    args.add_argument("--version", type=int)
    args.add_argument("--site", help="加入节点所属数据中心")
    args.add_argument("--standby", type=int, help="加入节点时指定额外的空节点作为热备")
    args.add_argument("--with-standby", action="store_true", help="一并下线热备")
    args.add_argument("--reseed", action="store_true", help="确认用新卷重建已隔离的节点")
    args.add_argument("--no-ha", action="store_true", help="仅在 start 时选择无热备模式")
    args.add_argument("--extras", action="store_true", help="额外启动 PG3、PG4")
    args.add_argument("--coordinator-dc", default="DC1")
    for kind in ("local", "remote"):
        args.add_argument(f"--{kind}-rtt-ms", type=float)
        args.add_argument(f"--{kind}-bandwidth", type=float)
    args.add_argument("--replace", action="store_true")
    args.add_argument("--media-id", help="复用 upload 已校验的同一份媒体")
    args.add_argument("--open", action="store_true")
    args.add_argument("--strategy", default="rbo", choices=["baseline", "rbo", "cbo"])
    for flag in ("redis", "intra", "inter", "simulate"):
        args.add_argument("--" + flag, action=argparse.BooleanOptionalAction, default=False)
    args.add_argument("--rtt-ms", type=float, default=10)
    args.add_argument("--bandwidth", type=float, default=12_500_000, help="字节/秒")
    args.add_argument("--readers", type=int, default=4)
    opt = args.parse_args()
    if opt.action in ("snapshot", "restore") and not opt.directory:
        args.error("Provide a snapshot directory")
    if (
        opt.action
        in (
            "drop",
            "move",
            "migrate",
            "switchover",
            "reset-empty",
            "arm",
            "promote",
            "disarm",
        )
        and opt.slot is None
    ):
        args.error("请指定 --slot")
    if opt.action in ("join", "move", "migrate", "arm") and opt.target is None:
        args.error("请指定 --target")
    if opt.no_ha and opt.action != "start":
        args.error("--no-ha 仅适用于 start")
    with exclusive():
        if opt.action in ("start", "stop"):
            if any(EXTERNAL):
                args.error("使用外部 DSN 时请单独管理服务")
            if opt.action == "start":
                from docker_admin import start

                start(opt.no_ha, opt.extras)
            else:
                compose("--profile", "extra", "stop")
            return
        if opt.action == "upload":
            print(json.dumps(media.upload(), indent=2))
            return
        db = Cluster()
        try:
            with standby.protection(db):
                if opt.action == "serve":
                    config = Config(**{k: getattr(opt, k) for k in Config.__dataclass_fields__})
                    runtime = Runtime(db, config, defer=True)
                    try:
                        runtime.admin = opt.admin
                        serve(runtime, opt.open, True)
                    finally:
                        runtime.close()
                    return
                result = command(db, opt)
                if result is not None:
                    print(json.dumps(result, indent=2, default=str))
        finally:
            db.close()


def command(db, opt):
    from placement import manage

    if opt.action == "promote":
        return manage(db, opt.action, opt.slot, fenced=opt.fenced)
    try:
        standby.preflight(db)
        db.recover()
    except standby.PROBE_ERRORS as exc:
        if opt.action == "status":
            return dict(status(db, offline=True), blocked=str(exc))
        raise
    if opt.action in (
        "join",
        "drop",
        "move",
        "migrate",
        "arm",
        "disarm",
        "switchover",
        "reset-empty",
    ):
        return manage(
            db,
            opt.action,
            opt.slot,
            opt.target,
            units=opt.units,
            version=opt.version,
            site=opt.site,
            standby=opt.standby,
            with_standby=opt.with_standby,
            reseed=opt.reseed,
        )
    if opt.action in ("snapshot", "restore"):
        from maintenance import snapshot

        return snapshot(db, opt.directory, opt.action == "restore")
    if opt.action == "load":
        pair = db.base_pair()
        require_inputs()
        if (
            any(
                db[i].execute("SELECT to_regclass('readlab.users') AS t").fetchone()["t"]
                for i in pair
            )
            and not opt.replace
        ):
            raise RuntimeError("数据库已有数据。重装需明确指定 --replace")
        info = media.reuse(opt.media_id) if opt.media_id else media.upload()
        return {"hdfs": info, "database": load(db, info["root"], replace=opt.replace)}
    if opt.action == "rebuild":
        with db.transaction():
            rebuild(db)
        return
    if opt.action == "bench":
        from benchmark import bench, bench_redis

        return bench_redis(db) if opt.redis else bench(db)
    if opt.action == "verify":
        from verify import audit

        return audit(db)
    if opt.action == "verify-media":
        return media.verify(media_root(db))
    return status(db)


if __name__ == "__main__":
    main()
