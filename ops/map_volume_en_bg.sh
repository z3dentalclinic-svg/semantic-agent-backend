#!/usr/bin/env bash
# Частота планировщика Google для подсказок живых попыток и ночного сбора (parser/map_volume_en.py) — в фоне. Запросы бесплатны, подсказки Google не спрашиваются.
# Модуль сервиса utils/keyword_planner.py только читается; сервис, парсеры, карта и фильтры не меняются и не перезапускаются. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-map-rebuild → ops/map_volume_en_bg.sh; читать — ops/map_volume_en_log.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-map-rebuild
SRC="$BASE/src_map"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-map-volume
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(free_mb) МБ"
if systemctl is-active --quiet $UNIT; then echo "уже запущено"; exit 0; fi
[ "$(free_mb)" -ge 1200 ] || { echo "мало свободной памяти — не запускаю"; exit 0; }
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
APP=$(systemctl show -p WorkingDirectory --value fgs-backend); [ -f "$APP/utils/keyword_planner.py" ] || APP=/opt/fgs/app
[ -f "$APP/utils/keyword_planner.py" ] || { echo "нет модуля планировщика"; exit 1; }
install -d -o fgs -g fgs -m 750 "$BASE/out/map-rebuild"
LOG="$BASE/out/map-rebuild/volume.log"
echo "=== $(date -u +'%F %T') UTC запуск" >> "$LOG"; chown fgs:fgs "$LOG"
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=15 -p OOMScoreAdjust=900 -p MemoryMax=1200M -p RuntimeMaxSec=7200 -p UMask=0027 -p StandardOutput="append:$LOG" -p StandardError="append:$LOG" \
  "$SVC_PY" -m parser.map_volume_en --out-base "$BASE/out" --app "$APP" || { echo "не удалось запустить"; exit 1; }
sleep 25
echo "состояние: $(systemctl is-active $UNIT || true)"
sed -n "$(grep -n '^=== ' "$LOG" | tail -1 | cut -d: -f1),\$p" "$LOG" | grep -vE 'http://|https://|@' | cut -c1-300 | tail -20
exit 0
