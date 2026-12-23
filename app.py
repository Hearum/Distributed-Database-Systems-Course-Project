"""ReadLab command-line interface and loopback-only HTTP server."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
import re
import threading
import time
from urllib.parse import urlsplit, parse_qsl
import webbrowser

import psycopg
from cluster import Cluster, NODES, EXTERNAL, control, exclusive
from dataset import DATA, ROOT, generate
from engine import load, rebuild
from service import article, browse, mutate, num, ranking, status

PORT = int(os.getenv("READLAB_PORT", "8765"))
URL = f"http://127.0.0.1:{PORT}"
db = Cluster()
lock = threading.Lock()


def api(method, path, q):
    if method == "GET" and path == "status":
        if db.pending:
            try:
                db.recover()
            except psycopg.Error:
                pass
        return status(db)
    if db.pending:
        db.recover()
    if method == "GET":
        if path == "browse":
            return browse(db, q)
        if path == "rank":
            return ranking(db, q["grain"], q["day"])
        if path == "article":
            return article(db, num(q["aid"]))
        if path == "dates":
            row = (
                db[1]
                .execute("""SELECT min(period) AS first,max(period) AS last,
                max(period) FILTER(WHERE period='2018-01-11') AS demo FROM popular_rank""")
                .fetchone()
            )
            return row
    if method == "POST":
        if path == "save":
            return mutate(db, q)
        if path == "rebuild":
            with db.transaction():
                rebuild(db)
            return dict(ok=True)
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
            with lock:
                start = time.perf_counter()
                result = api(self.command, name, params)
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
            self.reply(dict(error=str(exc).splitlines()[0] or "参数错误"), 400)
        except (psycopg.Error, OSError, RuntimeError) as exc:
            print(type(exc).__name__, exc, flush=True)
            self.reply(
                dict(
                    error="请求未完成，请检查节点状态和终端日志。写入失败时请先查询提交结果。"
                ),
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
                raise ValueError()
        except ValueError:
            return self.send_error(400)
        self.query(urlsplit(self.path).path.removeprefix("/api/"), obj)

    def do_GET(self):
        if not self.validate():
            return
        u = urlsplit(self.path)
        if u.path.startswith("/api/"):
            return self.query(u.path[5:], dict(parse_qsl(u.query)))
        if u.path in ("/", "/app.js", "/style.css", "/mark.svg"):
            path = ROOT / "web" / (u.path[1:] or "index.html")
        elif m := re.fullmatch(
            r"/media/(\d{1,10})/([A-Za-z0-9_]+\.(?:jpg|flv|txt|mp4))", u.path
        ):
            path = DATA / "articles" / ("article" + m[1]) / m[2]
        else:
            return self.send_error(404)
        if not path.is_file():
            return self.send_error(404)
        length = path.stat().st_size
        partial = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
        lo, hi = 0, length - 1
        if partial:
            lo = int(partial[1])
            hi = min(hi, int(partial[2] or hi))
            if lo > hi:
                return self.send_error(416)
        self.send_response(206 if partial else 200)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; frame-ancestors 'none'; object-src 'none'",
        )
        self.send_header("X-Content-Type-Options", "nosniff")
        if partial:
            self.send_header("Content-Range", f"bytes {lo}-{hi}/{length}")
        self.send_header(
            "Content-Type",
            mimetypes.guess_type(str(path))[0] or "application/octet-stream",
        )
        self.send_header("Content-Length", str(hi - lo + 1))
        self.end_headers()
        try:
            with path.open("rb") as f:
                f.seek(lo)
                left = hi - lo + 1
                while left:
                    chunk = f.read(min(left, 1024 * 256))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    left -= len(chunk)
        except (ConnectionResetError, BrokenPipeError):
            pass


def serve(open_page=False):
    print(f"ReadLab   {URL}   Ctrl+C 关闭", flush=True)
    with ThreadingHTTPServer(("127.0.0.1", PORT), Handler) as server:
        server.daemon_threads = False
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
            "load",
            "rebuild",
            "verify",
            "bench",
            "snapshot",
            "restore",
            "status",
        ],
    )
    args.add_argument("directory", nargs="?")
    args.add_argument("--replace", action="store_true")
    args.add_argument("--sample", action="store_true")
    args.add_argument("--open", action="store_true")
    opt = args.parse_args()
    if opt.action in ("snapshot", "restore") and not opt.directory:
        args.error("Provide a snapshot directory")
    with exclusive():
        managed = not any(EXTERNAL)
        try:
            if opt.action == "stop":
                if managed:
                    for i in NODES:
                        control(i, "stop")
                return
            if managed:
                for i in NODES:
                    control(i, "start")
            db.recover()
            if opt.action == "start":
                return
            if opt.action in ("snapshot", "restore"):
                from maintenance import snapshot

                snapshot(opt.directory, opt.action == "restore")
                return
            if opt.action in ("load", "serve"):
                present = [
                    bool(
                        db[i]
                        .execute("SELECT to_regclass('readlab.users') AS t")
                        .fetchone()["t"]
                    )
                    for i in NODES
                ]
                if not any(present) or (opt.action == "load" and opt.replace):
                    if opt.sample and not (DATA / "manifest.json").exists():
                        from sample import sample

                        sample()
                    generate()
                    print(json.dumps(load(db, replace=any(present)), indent=2))
                elif not all(present):
                    raise RuntimeError(
                        "Only one node initialized. Check DSNs or restore the pair."
                    )
                elif opt.action == "load":
                    raise RuntimeError(
                        "Data exists. Explicit --replace is required to overwrite it."
                    )
                if opt.action == "serve":
                    serve(opt.open)
                return
            if opt.action == "rebuild":
                with db.transaction():
                    rebuild(db)
                return
            if opt.action == "bench":
                from benchmark import bench

                result = bench(db)
            elif opt.action == "verify":
                from verify import audit

                result = audit(db)
            else:
                result = status(db)
            print(json.dumps(result, indent=2, default=str))
        finally:
            db.close()
            if managed and opt.action == "serve":
                for i in NODES:
                    control(i, "stop")


if __name__ == "__main__":
    main()
