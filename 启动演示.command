#!/bin/bash
set -eu
cd "$(dirname "$0")"
if [[ -z "${READLAB_DSN1:-}" ]]; then
  ./launch.sh start
fi
exec ./launch.sh serve --open
