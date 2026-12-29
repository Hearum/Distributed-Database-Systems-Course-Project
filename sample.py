"""Isolated correctness fixture only. Never imported by the application."""

import base64
import json
import subprocess
from datetime import datetime, timedelta, timezone

from dataset import DATA, HOME


def sample():
    if DATA != HOME / "data" or DATA.exists():
        raise ValueError("Set READLAB_DATA to a new READLAB_HOME/data for isolated tests")
    DATA.mkdir(parents=True)
    import imageio_ffmpeg

    def store(name, rows):
        with (DATA / (name + ".dat")).open("x", encoding="utf8") as f:
            for row in rows:
                print(json.dumps(row), file=f)

    start = datetime(2024, 2, 28, 23, tzinfo=timezone(timedelta(hours=8)))
    ts = str(int(start.timestamp() * 1000))
    users = [7, 82, 1009, 60013]
    store(
        "user",
        [
            {
                "id": f"u{x}",
                "uid": str(x),
                "name": f"user{x}",
                "gender": "",
                "email": "",
                "phone": "",
                "dept": "lab",
                "grade": "1",
                "language": "zh",
                "region": "Hong Kong" if x == 82 else "Beijing",
                "role": "reader",
                "preferTags": "",
                "obtainedCredits": "0",
                "timestamp": ts,
            }
            for x in users
        ],
    )
    aids = [3, 51, 123, 721, 4096, 7654, 90003]
    articles = []
    for i, aid in enumerate(aids):
        folder = DATA / "articles" / f"article{aid}"
        folder.mkdir(parents=True)
        (folder / "body.txt").write_text("The same text intentionally occurs in multiple files.")
        # The same tiny PNG at different paths exercises per-article storage.
        (folder / "pixel.png").write_bytes(
            base64.b64decode(
                "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
            )
        )
        video = ""
        if i < 2:
            video = "sample.flv"
            color = ["green", "yellow"][i]
            subprocess.run(
                [
                    imageio_ffmpeg.get_ffmpeg_exe(),
                    "-v",
                    "error",
                    "-f",
                    "lavfi",
                    "-i",
                    f"color={color}:s=160x120:d=1",
                    "-c:v",
                    "libx264",
                    str(folder / video),
                ],
                check=True,
            )
        articles.append(
            {
                "id": f"a{aid}",
                "aid": str(aid),
                "title": f"story {i}",
                "category": "technology" if i % 2 == 0 else "science",
                "abstract": "fixture",
                "articleTags": "",
                "authors": "test",
                "language": "en",
                "text": "body.txt",
                "image": "pixel.png",
                "video": video,
                "timestamp": ts,
            }
        )
    store("article", articles)
    rows = []
    for i in range(120):
        now = start + timedelta(hours=i // 2)
        rows.append(
            {
                "id": f"event-{i * 13}",
                "timestamp": str(int(now.timestamp() * 1000)),
                "uid": str(users[i % len(users)] if i % 7 == 0 else users[0]),
                "aid": str(aids[i % 6] if i % 5 == 0 else aids[0]),
                "readTimeLength": str(i),
                "agreeOrNot": str(i % 2),
                "commentOrNot": str(int(i % 3 == 0)),
                "shareOrNot": "0",
                "commentDetail": "",
            }
        )
    store("read", reversed(rows))


if __name__ == "__main__":
    sample()
