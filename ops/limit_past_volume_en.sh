#!/usr/bin/env bash
# Бесплатный запрос к планировщику Google: частота готовых подсказок solicitors (parser/limit_past_volume_en.py). Ключи — зашифрованной выгрузкой, на экран — числа.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_limit_seeds"
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch en-limit-live https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
SVC_PY=/opt/fgs/venv/bin/python
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-limit-live && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
APP=$(systemctl show -p WorkingDirectory --value fgs-backend); [ -f "$APP/utils/keyword_planner.py" ] || APP=/opt/fgs/app
[ -f "$APP/utils/keyword_planner.py" ] || { echo "нет модуля планировщика"; exit 1; }
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=15 -p OOMScoreAdjust=900 -p MemoryMax=1500M -p RuntimeMaxSec=900 -p UMask=0027 \
  "$SVC_PY" -m parser.limit_past_volume_en --out-base "$BASE/out" --app "$APP" 2>&1 | cut -c1-3400
exit 0
