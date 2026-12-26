"""Immutable inputs produced separately by the course generator."""

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
HOME = Path(os.getenv("READLAB_HOME", ROOT / "run")).expanduser().resolve()
DATA = Path(os.getenv("READLAB_DATA", ROOT.parent / "db-generation")).expanduser().resolve()


def require_inputs():
    for name in ("user.dat", "article.dat", "read.dat", "articles"):
        path = DATA / name
        if not (path.is_dir() if name == "articles" else path.is_file()):
            raise FileNotFoundError(f"缺少 {path}，请先运行老师的原始生成器并设置 READLAB_DATA")


def records(name):
    with (DATA / (name + ".dat")).open(encoding="utf8") as f:
        for line in f:
            yield json.loads(line)
