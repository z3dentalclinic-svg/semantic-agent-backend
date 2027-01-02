#!/usr/bin/env bash
# ПЛАТНО: бриф двум сильным моделям (gpt-6.3-astra и gemini-4-carbon) по карте EN — parser/map_brief_en.py с заданием ops/map_brief2_en.json, в фоне.
# Просьба Andrew 02.01.2027, 06:00. По одному вызову на модель, предел ответа 64 000 токенов вместе с размышлением: не больше $2,6 + $1,3. Ничего не меняет и не удаляет.
# Ключи поставщиков процесс берёт из настроек сервиса и на экран не выводит. Ключей из прогонов в вопросе нет. Читать ответ — ops/map_brief2_en_log.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-map-rebuild
SRC="$BASE/src_map_crawl"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-map-brief
ONLY="${ONLY:-astra,carbon}"
if systemctl is-active --quiet $UNIT; then echo "уже запущено"; exit 0; fi
systemctl is-active --quiet fgs-map-check && { echo "идёт живая проверка — папку кода не трогаю"; exit 0; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD || { echo "не удалось обновить код"; exit 1; }
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
LOG="$BASE/out/map-check/brief.log"
echo "=== $(date -u +'%F %T') UTC бриф: $ONLY" >> "$LOG"; chown fgs:fgs "$LOG"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=10 -p MemoryMax=600M -p RuntimeMaxSec=3000 -p UMask=0027 \
  -p StandardOutput="append:$LOG" -p StandardError="append:$LOG" \
  "$SVC_PY" -m parser.map_brief_en --brief ops/map_brief2_en.json --only "$ONLY" || { echo "не удалось запустить"; exit 1; }
sleep 15
echo "состояние: $(systemctl is-active $UNIT || true)"
sed -n "$(grep -n '^=== ' "$LOG" | tail -1 | cut -d: -f1),\$p" "$LOG" | grep -vE 'https?://|sk-' | cut -c1-400 | tail -8
exit 0
