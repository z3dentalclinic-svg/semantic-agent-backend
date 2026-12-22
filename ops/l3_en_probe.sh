#!/usr/bin/env bash
# Точечная проверка инструкции L3 EN с правилами на пробных ключах (parser/l3_probe_en.py, ops/l3_en_probe.json).
# ПЛАТНЫЕ вызовы, несколько центов. Ничего не меняет, сервис не трогает. Ключи — из настроек сервиса, на экран не выводятся.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l3_en_probe.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
MODELS="hydro:low,luna:low"
CARDS=3
[ -d "$BASE/src" ] || { echo "нет установки"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=300 \
  "$SVC_PY" -m parser.l3_probe_en --probe ops/l3_en_probe.json --models "$MODELS" --cards "$CARDS" 2>&1 | grep -vE '^\s*$' || echo "проба завершилась с ошибкой"
echo "сервис: $(systemctl is-active fgs-backend || true)"
