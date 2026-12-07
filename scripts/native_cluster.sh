#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${ROOT}/.venv/bin/python"
[ -x "$PYTHON" ] || PYTHON="${ROOT}/.venv/Scripts/python.exe"
[ -x "$PYTHON" ] || PYTHON="python3"
cd "$ROOT"
exec "$PYTHON" -m scripts.native_cluster "$@"
