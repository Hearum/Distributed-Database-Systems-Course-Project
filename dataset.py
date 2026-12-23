"""Deterministic port of the course genTable_mongoDB10G.py generator."""

import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import time

ROOT = Path(__file__).resolve().parent
HOME = Path(os.environ.get("READLAB_HOME", ROOT.parent / "run")).expanduser().resolve()
DATA = Path(os.environ.get("READLAB_DATA", HOME / "data")).expanduser().resolve()
SEED = 2026


def sources(dest, source):
    """Only extract the three input directories. Do not execute code from RAR."""
    if source.is_dir():
        return source
    if not source.is_file():
        raise FileNotFoundError(
            "请将 db-generation.rar 放到 ReadLab 旁，或设置 READLAB_SOURCE 指向压缩包或解压目录。"
        )
    dest.mkdir(parents=True, exist_ok=True)
    tar = shutil.which("bsdtar") or "tar"
    subprocess.run(
        [tar, "-xf", str(source), "-C", str(dest), "bbc_news_texts", "image", "video"],
        check=True,
    )
    return dest


def generate(source=None, size="10G", seed=SEED, counts=(10000, 10000, 1000000)):
    if (DATA / "manifest.json").is_file():
        return
    if DATA != HOME / "data":
        # External .dat + articles tree, always read-only.
        for item in ("user.dat", "article.dat", "read.dat", "articles"):
            if not (DATA / item).exists():
                raise ValueError(f"Missing {item} in READLAB_DATA")
        return
    if DATA.exists() and any(DATA.iterdir()):
        raise ValueError("数据目录已存在且没有清单。请使用空的 READLAB_HOME。")
    start = time.perf_counter()
    pvideo = {"10G": 0.05, "50G": 0.40, "100G": 0.90}[size]
    src = Path(
        source or os.environ.get("READLAB_SOURCE", ROOT.parent / "db-generation.rar")
    ).expanduser()
    work = HOME / "building"
    work.mkdir(parents=True, exist_ok=False)
    media = sources(work / "input", src)
    gen = random.Random(seed)
    r, randint = gen.random, gen.randint
    nuser, narticle, nread = counts
    regions, languages = [], []
    print(f"Generating {size}, seed={seed}, {counts}", flush=True)
    with (work / "user.dat").open("w") as f:
        for i in range(nuser):
            obj = dict(
                timestamp=str(1506328859000 + i),
                id=f"u{i}",
                uid=str(i),
                name=f"user{i}",
                gender="male" if r() > 0.33 else "female",
                email=f"email{i}",
                phone=f"phone{i}",
                dept=f"dept{int(r() * 20)}",
                grade=f"grade{int(r() * 4 + 1)}",
                language="en" if r() > 0.8 else "zh",
                region="Beijing" if r() > 0.4 else "Hong Kong",
                role=f"role{int(r() * 3)}",
                preferTags=f"tags{int(r() * 50)}",
                obtainedCredits=str(int(r() * 100)),
            )
            regions.append(obj["region"])
            print(json.dumps(obj), file=f)

    import imageio_ffmpeg

    previews = work / "previews"
    previews.mkdir(exist_ok=True)
    for k in [1, 2]:
        subprocess.run(
            [
                imageio_ffmpeg.get_ffmpeg_exe(),
                "-v",
                "error",
                "-y",
                "-i",
                str(media / "video" / f"video{k}.flv"),
                "-c",
                "copy",
                "-movflags",
                "+faststart",
                str(previews / f"{k}.mp4"),
            ],
            check=True,
        )
    files = [
        sorted((media / "bbc_news_texts" / cat).glob("*.txt"))
        for cat in ["business", "entertainment", "sport", "tech"]
    ]
    stats = dict(
        size=size,
        seed=seed,
        users=nuser,
        articles=narticle,
        reads=nread,
        images=0,
        videos=0,
        media_bytes=0,
    )

    def link(path, dest, original=True):
        if original:
            stats["media_bytes"] += path.stat().st_size
        dest.unlink(missing_ok=True)
        try:
            os.link(path, dest)
        except OSError:
            shutil.copyfile(path, dest)

    # For an external directory, isolate the immutable files from subsequent edits.
    if src.is_dir():
        for folder in ("bbc_news_texts", "image", "video"):
            shutil.copytree(src / folder, work / "input" / folder, dirs_exist_ok=True)
        media = work / "input"
        files = [[media / p.relative_to(src) for p in group] for group in files]
    with (work / "article.dat").open("w") as f:
        for i in range(narticle):
            obj = dict(
                id=f"a{i}",
                timestamp=str(1506000000000 + i),
                aid=str(i),
                title=f"title{i}",
                category="science" if r() > 0.55 else "technology",
                abstract=f"abstract of article {i}",
                articleTags=f"tags{int(r() * 50)}",
                authors=f"author{int(r() * 2000)}",
                language="en" if r() > 0.5 else "zh",
                text=f"text_a{i}.txt",
            )
            dest = work / "articles" / f"article{i}"
            dest.mkdir(parents=True, exist_ok=True)
            link(gen.choice(gen.choice(files)), dest / obj["text"])
            images = [f"image_a{i}_{j}.jpg" for j in range(randint(1, 3))]
            obj["image"] = ",".join(images) + ","
            for name in images:
                link(media / "image" / f"{randint(0, 599)}.jpg", dest / name)
            stats["images"] += len(images)
            obj["video"] = ""
            if r() < pvideo:
                k = 1 if r() < 0.5 else 2
                obj["video"] = f"video_a{i}_video.flv"
                link(media / "video" / f"video{k}.flv", dest / obj["video"])
                link(previews / f"{k}.mp4", dest / "preview.mp4", False)
                stats["videos"] += 1
            languages.append(obj["language"])
            print(json.dumps(obj), file=f)

    rates = {
        ("Beijing", "en"): (0.6, 0.2, 0.2, 0.1),
        ("Beijing", "zh"): (1, 0.3, 0.3, 0.2),
        ("Hong Kong", "en"): (1, 0.3, 0.3, 0.2),
        ("Hong Kong", "zh"): (0.8, 0.2, 0.2, 0.1),
    }
    with (work / "read.dat").open("w") as f:
        for i in range(nread):
            while True:
                u, a = int(r() * nuser), int(r() * narticle)
                p, like, comment, share = rates[regions[u], languages[a]]
                if r() <= p:
                    break
            obj = dict(
                timestamp=str(1506332297000 + i * 10000),
                id=f"r{i}",
                uid=str(u),
                aid=str(a),
                readTimeLength=str(int(r() * 100)),
                agreeOrNot=str(int(r() < like)),
                commentOrNot=str(int(r() < comment)),
                shareOrNot=str(int(r() < share)),
                commentDetail=f"comments to this article: ({u},{a})",
            )
            print(json.dumps(obj), file=f)
    shutil.rmtree(work / "input")
    shutil.rmtree(previews)
    stats["seconds"] = round(time.perf_counter() - start, 3)
    (work / "manifest.json").write_text(json.dumps(stats, indent=2))
    work.rename(DATA)
    print(stats, flush=True)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("source", nargs="?")
    parser.add_argument("--size", choices=["10G", "50G", "100G"], default="10G")
    parser.add_argument("--seed", type=int, default=SEED)
    args = parser.parse_args()
    generate(args.source, args.size, args.seed)
