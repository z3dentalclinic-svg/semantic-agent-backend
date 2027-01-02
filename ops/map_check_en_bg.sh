#!/usr/bin/env bash
# ЖИВЫЕ ЗАПРОСЫ к подсказкам Google (parser/map_check_en.py): прежняя и новая карта на семи сидах, которых в сборке новой карты не было, — в фоне.
# Запуски разрешены Andrew 02.01.2027: 04:05 («да», 56 000 запросов) и 05:36 («делай все что нужно… ищи решение»), платных нет. Отдельный процесс из отдельной папки кода (ветка en-map-rebuild): сервис, прежняя карта,
# генераторы, парсеры и фильтры не меняются и не перезапускаются. Темп — общая отправка send_pool_en. Пул один: скрипт ждёт, пока он свободен. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-map-rebuild → ops/map_check_en_bg.sh; читать — ops/map_check_en_log.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-map-rebuild
SRC="$BASE/src_map_crawl"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-map-check
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(free_mb) МБ; исследование: $(systemctl is-active fgs-research-new 2>/dev/null || true)"
if systemctl is-active --quiet $UNIT; then echo "уже запущено"; exit 0; fi
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
ENVV=()
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  while IFS= read -r L; do [ -n "$L" ] && ENVV+=(-E "$L"); done < <(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^((SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR)=' || true)
fi
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " ${ENVV[*]:-}" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV+=(-E "$V=$D"); break; fi
  done
done
install -d -o fgs -g fgs -m 750 "$BASE/out/map-check" "$BASE/out/map-rebuild"
install -d -o fgs -g fgs -m 770 /var/data/en_send_pool
LOG="$BASE/out/map-check/bg.log"
echo "=== $(date -u +'%F %T') UTC запуск" >> "$LOG"; chown fgs:fgs "$LOG"
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=5 -p OOMScoreAdjust=900 -p MemoryMax=2800M -p RuntimeMaxSec=57600 -p UMask=0027 \
  -p StandardOutput="append:$LOG" -p StandardError="append:$LOG" \
  "$SVC_PY" -m parser.map_check_en --out-base "$BASE/out" --wait-hours 2 || { echo "не удалось запустить"; exit 1; }
sleep 6
echo "состояние: $(systemctl is-active $UNIT || true)"
tail -n 5 "$LOG" | grep -vE 'http://|https://|@' | cut -c1-300
exit 0
