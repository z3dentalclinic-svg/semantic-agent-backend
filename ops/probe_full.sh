#!/usr/bin/env bash
# То же, что ops/probe.sh, плюс загрузка моделей эмбеддингов и import main целиком.
set -uo pipefail
systemd-run --quiet --wait --pipe --collect \
  -p User=fgs -p Group=fgs -p WorkingDirectory=/opt/fgs/app \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home \
  /opt/fgs/venv/bin/python -u ops/probe.py --models --main
