#!/bin/bash
set -eu
cd "$(dirname "$0")"
umask 077
export PYTHONDONTWRITEBYTECODE=1
if [[ ! -x .venv/bin/python ]]; then
  if command -v python3.12 >/dev/null; then default_py=python3.12; else default_py=python3; fi
  "${PYTHON:-$default_py}" -m venv .venv
fi
py=.venv/bin/python
"$py" -c 'import sys;assert sys.version_info >= (3,10), "请使用 Python 3.10+"'
if ! "$py" -c 'import psycopg,imageio_ffmpeg,redis,requests' 2>/dev/null; then
  "$py" -m pip --version >/dev/null 2>&1 || "$py" -m ensurepip
  "$py" -m pip install -r requirements.txt
fi
if [[ ! -f .env && -z "${READLAB_DSN1:-}" && -z "${READLAB_PASSWORD:-}" ]]; then
  "$py" -c 'import secrets;open(".env","x").write("READLAB_PASSWORD="+secrets.token_hex(32)+"\n")'
fi
if [[ $# == 0 ]]; then set -- serve --open; fi
exec "$py" app.py "$@"
