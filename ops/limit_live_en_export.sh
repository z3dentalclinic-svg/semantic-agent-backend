#!/usr/bin/env bash
# Только чтение, без сети: ответы живого разбора (parser/limit_live_en.py --export) — зашифрованной выгрузкой, ключ ops/export_pub_limit.pem.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_limit_live"
SVC_PY=/opt/fgs/venv/bin/python
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-limit-live && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=15 -p OOMScoreAdjust=900 -p MemoryMax=1500M -p RuntimeMaxSec=900 -p UMask=0027 \
  "$SVC_PY" -m parser.limit_live_en --out-base "$BASE/out" --export 2>&1 | cut -c1-3400
exit 0
