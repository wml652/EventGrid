#!/usr/bin/env bash
set -euo pipefail

echo "Waiting for Docker daemon..."
for i in $(seq 1 60); do
  if docker info >/dev/null 2>&1; then
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "Docker daemon did not become ready in time" >&2
    exit 1
  fi
  sleep 1
done

export EVENTGRID_PROFILE=docker
docker compose up -d --build --wait
.venv/bin/python -m src.db.migrate
