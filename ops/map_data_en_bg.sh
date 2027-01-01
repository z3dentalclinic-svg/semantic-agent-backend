#!/usr/bin/env bash
# Выгрузка ГОТОВЫХ ответов для пересборки карты EN (parser/map_data_en.py) — в фоне. Только чтение: к Google не ходит, платных запросов нет.
# Сервис, парсеры, генераторы, карта и фильтры не меняются и не перезапускаются. Результат — зашифрованные файлы в out/map-rebuild. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-map-rebuild → ops/map_data_en_bg.sh; читать — ops/map_data_en_log.sh; забрать — ops/map_data_en_print.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-map-rebuild
SRC="$BASE/src_map"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-map-data
NEED_MB=1900
MEM_MAX=1800M
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(free_mb) МБ; исследование: $(systemctl is-active fgs-research-new 2>/dev/null || true)"
if systemctl is-active --quiet $UNIT; then echo "уже запущено"; exit 0; fi
[ "$(free_mb)" -ge "$NEED_MB" ] || { echo "мало свободной памяти — не запускаю"; exit 0; }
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
install -d -o fgs -g fgs -m 750 "$BASE/out/map-rebuild"
LOG="$BASE/out/map-rebuild/bg.log"
echo "=== $(date -u +'%F %T') UTC запуск" >> "$LOG"; chown fgs:fgs "$LOG"
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=15 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax="$MEM_MAX" -p RuntimeMaxSec=7200 -p UMask=0027 \
  -p StandardOutput="append:$LOG" -p StandardError="append:$LOG" \
  "$SVC_PY" -m parser.map_data_en --out-base "$BASE/out" || { echo "не удалось запустить"; exit 1; }
sleep 20
echo "состояние: $(systemctl is-active $UNIT || true)"
sed -n "$(grep -n '^=== ' "$LOG" | tail -1 | cut -d: -f1),\$p" "$LOG" | grep -vE 'http://|https://|@' | cut -c1-400 | tail -20
exit 0
