#!/bin/bash
set -eu
cd "$(dirname "$0")"
export READLAB_HOME="${READLAB_HOME:-$(cd .. && pwd)/run}"
export READLAB_SOURCE="${READLAB_SOURCE:-$(cd .. && pwd)/db-generation.rar}"
export PYTHONDONTWRITEBYTECODE=1
if [[ ! -e "$READLAB_SOURCE" && -f "$HOME/Downloads/数据库大作业/db-generation.rar" ]]; then
  export READLAB_SOURCE="$HOME/Downloads/数据库大作业/db-generation.rar"
fi
envpy="$READLAB_HOME/env/bin/python"
if [[ ! -x "$envpy" ]]; then
  for py in "${PYTHON:-python3.12}" python3.11 python3.10 python3 /opt/homebrew/opt/python@3.12/bin/python3.12 ../run/env/bin/python; do
    if "$py" -c 'import sys;assert (3,10)<=sys.version_info[:2]<=(3,12)' 2>/dev/null; then
      umask 077
      mkdir -p "$READLAB_HOME"
      "$py" -m venv "$READLAB_HOME/env"
      break
    fi
  done
fi
if [[ ! -x "$envpy" ]]; then
  echo "请安装 Python 3.12，或将 PYTHON 指向 3.10 至 3.12 的可执行文件。"
  exit 1
fi
if ! "$envpy" -c 'import pgserver,psycopg,imageio_ffmpeg' 2>/dev/null; then
  "$envpy" -m pip install --no-cache-dir --only-binary=:all: -r requirements.txt
fi
if [[ $# == 0 ]]; then set -- serve --open; fi
exec "$envpy" app.py "$@"
