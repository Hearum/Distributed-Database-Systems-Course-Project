"""ReadLab command-line interface and loopback-only HTTP server."""

import argparse
import json
import mimetypes
import os
import re
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, unquote, urlsplit
from uuid import uuid4

import psycopg

import media
from cluster import EXTERNAL, NODES, Cluster, compose, exclusive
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
    if method == "GET" and path == "status":
        t = time.perf_counter()
        db = Cluster()
        try:
            try:
                runtime.recover()
            except psycopg.Error:
                pass
            with runtime.gate.acquire(False):
                result = status(db)
                result["pending"] = runtime.writer.pending
            for row in result["nodes"]:
                row["redis"] = runtime.agents[row["i"]].cache.status()
            result["metrics"] = runtime.metrics.snapshot(
                q.get("run_id"), int(q["node"]) if q.get("node") else None
            )
            result["sampling_ms"] = round((time.perf_counter() - t) * 1000, 2)
            return result
        finally:
            db.close()
    if (method == "GET" and path in ("dates", "browse", "rank", "article")) or (
        method == "POST" and path in ("save", "rebuild")
    ):
        request_id = uuid4().hex
        result = runtime.execute(path, q, request_id=request_id)
        result["request_id"] = request_id
        # The public interface exposes data, not routing or experimental settings.
        for key in ("remote", "nodes", "source"):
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
        except (psycopg.Error, OSError, RuntimeError) as exc:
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
        if u.path in ("/", "/monitor", "/monitor.js", "/app.js", "/style.css", "/mark.svg"):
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
            path = media.remote_name(
                self.server.root, m[2], name + ".mp4" if preview else name, preview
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


def serve(runtime, open_page=False):
    with ThreadingHTTPServer(("127.0.0.1", PORT), Handler) as server:
        server.daemon_threads = False
        server.runtime = runtime
        server.root = media_root(runtime.writer)
        print(f"ReadLab   {URL}   监控 {URL}/monitor   Ctrl+C 关闭", flush=True)
        if open_page:
            webbrowser.open(URL)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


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
        ],
    )
    args.add_argument("directory", nargs="?")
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
    with exclusive():
        if opt.action in ("start", "stop"):
            if any(EXTERNAL):
                args.error("使用外部 DSN 时请单独管理服务")
            if opt.action == "start":
                compose("up", "-d", "--wait", "--wait-timeout", "210")
            else:
                compose("stop")
            return
        if opt.action == "upload":
            print(json.dumps(media.upload(), indent=2))
            return
        db = Cluster()
        try:
            db.recover()
            if opt.action in ("snapshot", "restore"):
                from maintenance import snapshot

                snapshot(db, opt.directory, opt.action == "restore")
                return
            if opt.action == "load":
                require_inputs()
                present = [
                    db[i].execute("SELECT to_regclass('readlab.users') AS t").fetchone()["t"]
                    for i in NODES
                ]
                if any(present) and not opt.replace:
                    raise RuntimeError("数据库已有数据。重装需明确指定 --replace")
                info = media.reuse(opt.media_id) if opt.media_id else media.upload()
                result = {"hdfs": info, "database": load(db, info["root"], replace=any(present))}
            elif opt.action == "serve":
                if (
                    not db[2]
                    .execute("SELECT to_regclass('readlab.media_config') AS t")
                    .fetchone()["t"]
                ):
                    raise RuntimeError("请先执行 ./launch.sh load")
                config = Config(**{k: getattr(opt, k) for k in Config.__dataclass_fields__})
                runtime = Runtime(db, config)
                try:
                    serve(runtime, opt.open)
                finally:
                    runtime.close()
                return
            elif opt.action == "rebuild":
                with db.transaction():
                    rebuild(db)
                return
            elif opt.action == "bench":
                from benchmark import bench, bench_redis

                result = bench_redis(db) if opt.redis else bench(db)
            elif opt.action == "verify":
                from verify import audit

                result = audit(db)
            elif opt.action == "verify-media":
                result = media.verify(media_root(db))
            else:
                result = status(db)
            print(json.dumps(result, indent=2, default=str))
        finally:
            db.close()


if __name__ == "__main__":
    main()
