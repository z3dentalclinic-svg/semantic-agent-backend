#!/usr/bin/env bash
# Только чтение и счёт на процессоре: насколько бесплатные слои фильтров EN на подсказках прогона повторяют готовый итог фильтров (parser/map_words_en.py).
# К Google не ходит, платных вызовов нет, фильтры и сервис не меняются. На экран — только числа. Запуск: Actions → «Server task» → ветка en-map-rebuild → ops/map_words_en_check.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-map-rebuild
SRC="$BASE/src_map"
SVC_PY=/opt/fgs/venv/bin/python
[ -d "$SRC/.git" ] || { echo "нет папки кода"; exit 1; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD || { echo "не удалось обновить код"; exit 1; }
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1); свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
T=$(mktemp)
systemd-run --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" -p EnvironmentFile=-/opt/fgs/server.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" -E GEOBASE_PATH=/var/data/geobase.sqlite \
  -p Nice=15 -p OOMScoreAdjust=900 -p MemoryMax=2000M -p RuntimeMaxSec=500 -p UMask=0027 \
  "$SVC_PY" -m parser.map_words_en --out-base "$BASE/out" > "$T" 2>&1; CODE=$?
grep -vE 'Warning|warn|Fetching|%\||https?://|^\s*$|^Running as|^Finished|^Main processes|^Service runtime|^CPU time|^Memory|^IO|^IP' "$T" | cut -c1-900 | tail -40
[ "$CODE" = 0 ] || { echo "код выхода $CODE"; grep -E 'Finished|Main processes|Memory peak|Error|error' "$T" | cut -c1-200 | tail -6; }
rm -f "$T"
exit 0
