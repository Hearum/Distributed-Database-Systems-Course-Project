"""WebHDFS for the two local Docker DataNodes. Originals are immutable per load."""

import json
import os
import re
import subprocess
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import local
from urllib.parse import quote, urlsplit
from uuid import uuid4

import requests

from dataset import DATA, HOME, records, require_inputs


def hdfs_ports():
    keys = ("READLAB_NN_PORT", "READLAB_DN1_PORT", "READLAB_DN2_PORT")
    values = [os.getenv(k) for k in keys]
    if not any(values) and not os.getenv("READLAB_TEST"):
        return (59870, 59864, 59865)
    if os.getenv("READLAB_RELATIONAL_ONLY") == "1":
        return (None, None, None)
    if not all(values) or len(set(values)) != 3:
        raise ValueError("请完整配置隔离的 WebHDFS 端口")
    ports = tuple(map(int, values))
    if any(not 1 <= p <= 65535 for p in ports) or len(set(ports)) != 3:
        raise ValueError("无效的 WebHDFS 端口")
    if os.getenv("READLAB_TEST") and set(ports) & {59870, 59864, 59865}:
        raise ValueError("测试环境禁止使用日常 WebHDFS 端口")
    return ports


nn, dn1, dn2 = hdfs_ports()
NN = f"http://127.0.0.1:{nn}/webhdfs/v1"
PORTS = {"datanode1": dn1, "datanode2": dn2}


def manifest_paths(root, folder=HOME):
    if not re.fullmatch(r"/readlab/[0-9a-f]{32}", root):
        raise ValueError("无效的媒体根路径")
    name = root.split("/")[-1]
    a, b = folder / (name + ".json"), folder / (name + ".jsonl")
    if not b.is_file() or json.loads(a.read_text())["root"] != root:
        raise ValueError("媒体清单不匹配")
    return a, b


_thread = local()


def request(method, path, op, data=None, stream=False, **params):
    if not nn or os.getenv("READLAB_RELATIONAL_ONLY") == "1":
        raise OSError("当前环境未启用 HDFS")
    if not hasattr(_thread, "http"):
        _thread.http = requests.Session()
        _thread.http.trust_env = False
    http = _thread.http
    redirect = op in ("CREATE", "OPEN")
    if redirect:
        params["noredirect"] = "true"
    r = http.request(
        method,
        NN + quote(path),
        params={"op": op, "user.name": "hadoop", **params},
        allow_redirects=False,
        timeout=(5, 90),
    )
    if r.status_code == 404:
        raise FileNotFoundError(path)
    r.raise_for_status()
    if not redirect:
        return r.json()
    url = urlsplit(r.json()["Location"])
    if url.hostname not in PORTS or url.port != 9864:
        raise OSError("Unknown HDFS DataNode")
    target = f"http://127.0.0.1:{PORTS[url.hostname]}{url.path}?{url.query}"
    r = http.request(
        method,
        target,
        data=data,
        stream=stream,
        allow_redirects=False,
        timeout=(5, 120),
        headers={"Content-Type": "application/octet-stream"},
    )
    r.raise_for_status()
    return r


def remote_name(root, aid, name, preview=False):
    if not name or name in (".", "..") or "/" in name or "\\" in name or "\0" in name:
        raise ValueError("媒体文件名无效")
    folder = "previews" if preview else "articles"
    return f"{root}/{folder}/article{int(aid)}/{name}"


def size(path):
    info = request("GET", path, "GETFILESTATUS")["FileStatus"]
    if info["type"] != "FILE":
        raise FileNotFoundError(path)
    return info["length"]


def read(path, start=0, length=None):
    params = {"offset": start}
    if length is not None:
        params["length"] = length
    return request("GET", path, "OPEN", stream=True, **params)


def digest(stream):
    h = sha256()
    for chunk in iter(lambda: stream.read(256 * 1024), b""):
        h.update(chunk)
    return h.hexdigest()


def check_file(path, length, checksum):
    with read(path) as remote:
        if (
            int(remote.headers.get("Content-Length", length)) != length
            or digest(remote.raw) != checksum
        ):
            raise OSError(f"HDFS checksum mismatch: {path}")
    blocks = request("GET", path, "GETFILEBLOCKLOCATIONS")["BlockLocations"]["BlockLocation"]
    if sum(b["length"] for b in blocks) != length or any(len(set(b["hosts"])) != 2 for b in blocks):
        raise OSError(f"Missing block replicas: {path}")


def put(path, src):
    with src.open("rb") as f:
        length = src.stat().st_size
        checksum = digest(f)
        f.seek(0)
        request("PUT", path, "CREATE", data=f, overwrite="true", replication=2).close()
    check_file(path, length, checksum)
    return {"path": path, "size": length, "sha256": checksum}


def files(root):
    for a in records("article"):
        aid = int(a["aid"])
        for kind in ("text", "image", "video"):
            for name in filter(None, a[kind].split(",")):
                path = remote_name(root, aid, name)
                src = DATA / "articles" / f"article{aid}" / name
                if not src.is_file() or not src.resolve().is_relative_to(DATA):
                    raise FileNotFoundError(src)
                yield path, src, kind


def transfer(job):
    path, src, kind = job
    with TemporaryDirectory() as tmp:
        items = [(kind, path, src)]
        if kind == "video":
            import imageio_ffmpeg

            preview = Path(tmp) / "preview.mp4"
            subprocess.run(
                [
                    imageio_ffmpeg.get_ffmpeg_exe(),
                    "-v",
                    "error",
                    "-nostdin",
                    "-i",
                    str(src),
                    "-c",
                    "copy",
                    "-movflags",
                    "+faststart",
                    str(preview),
                ],
                check=True,
            )
            items.append(("preview", path.replace("/articles/", "/previews/") + ".mp4", preview))
        results = []
        for label, dest, file in items:
            for attempt in range(4):
                try:
                    results.append(dict(put(dest, file), kind=label))
                    break
                except OSError:
                    if attempt == 3:
                        raise
                    time.sleep(2**attempt)
        return results


def upload():
    require_inputs()
    HOME.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    root = "/readlab/" + uuid4().hex
    jobs = list(files(root))
    if len({j[0] for j in jobs}) != len(jobs):
        raise ValueError("duplicate media path")
    summary = Counter()
    print("HDFS", root, len(jobs), "original files", flush=True)
    with (HOME / (root.split("/")[-1] + ".jsonl")).open("x") as manifest:
        pool = ThreadPoolExecutor(max_workers=int(os.getenv("READLAB_UPLOAD_WORKERS", "12")))
        try:
            for i, entries in enumerate(pool.map(transfer, jobs), 1):
                for row in entries:
                    print(json.dumps(row), file=manifest)
                    summary[row["kind"]] += 1
                    summary["preview_bytes" if row["kind"] == "preview" else "original_bytes"] += (
                        row["size"]
                    )
                if i % 500 == 0:
                    manifest.flush()
                    print(i, "/", len(jobs), round(time.monotonic() - start, 1), "s", flush=True)
        finally:
            pool.shutdown(cancel_futures=True)
    summary["replicated_bytes"] = 2 * (summary["original_bytes"] + summary["preview_bytes"])
    result = dict(
        summary,
        root=root,
        seconds=round(time.monotonic() - start, 2),
        article_sha256=sha256((DATA / "article.dat").read_bytes()).hexdigest(),
    )
    (HOME / (root.split("/")[-1] + ".json")).write_text(json.dumps(result, indent=2))
    return result


def reuse(identifier):
    if not re.fullmatch("[0-9a-f]{32}", identifier):
        raise ValueError("Invalid upload identifier")
    info = json.loads((HOME / f"{identifier}.json").read_text())
    if (
        info["root"] != "/readlab/" + identifier
        or info["article_sha256"] != sha256((DATA / "article.dat").read_bytes()).hexdigest()
    ):
        raise ValueError("上传记录与输入不符")
    request("GET", info["root"], "GETFILESTATUS")
    with (HOME / f"{identifier}.jsonl").open() as f:
        manifest = {row["path"]: row for row in map(json.loads, f) if row["kind"] != "preview"}
    for path, src, _ in files(info["root"]):
        with src.open("rb") as f:
            if digest(f) != manifest.pop(path)["sha256"]:
                raise ValueError(f"媒体内容已变化，请重新上传 {src}")
    if manifest:
        raise ValueError("多余的媒体记录")
    return info


def verify(root):
    identifier = root.split("/")[-1]
    info = reuse(identifier)

    def verify_entry(row):
        check_file(row["path"], row["size"], row["sha256"])

    with ThreadPoolExecutor(max_workers=12) as pool, (HOME / f"{identifier}.jsonl").open() as f:
        for _ in pool.map(verify_entry, map(json.loads, f)):
            pass
    return info


if __name__ == "__main__":
    print(json.dumps(upload(), indent=2))
