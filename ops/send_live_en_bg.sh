#!/usr/bin/env bash
# Живая проверка общей очереди EN-парсеров под нагрузкой без остановок (parser/send_live_en.py, задание ops/send_live_en_job.json).
# Отдельный процесс из отдельной папки кода (ветка en-send-pool): сервис fgs-backend не меняется и не перезапускается, карты и результаты не пишутся.
# Работает в фоне, очередь Actions не держит; вывод — out/send-live/bg.log, читать — ops/send_live_en_log.sh. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-send-pool → ops/send_live_en_bg.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-send-pool
SRC="$BASE/src_send"
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=2500

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(free_mb) МБ"
[ "$(free_mb)" -ge "$NEED_MB" ] || { echo "мало свободной памяти — останов"; exit 1; }
if systemctl is-active --quiet fgs-send-live; then echo "проверка уже идёт"; exit 0; fi

URL=$(sudo -u fgs -H git -C "$BASE/src" remote get-url origin)
if [ ! -d "$SRC/.git" ]; then
  sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" "$URL" "$SRC" || { echo "не удалось скачать код"; exit 1; }
fi
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')

ENVV=()
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  while IFS= read -r L; do [ -n "$L" ] && ENVV+=(-E "$L"); done < <(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^((SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR|GEOBASE_PATH)=' || true)
fi
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " ${ENVV[*]:-}" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV+=(-E "$V=$D"); break; fi
  done
done
install -d -o fgs -g fgs -m 750 "$BASE/out/send-live"
install -d -o fgs -g fgs -m 770 /var/data/en_send_pool
echo "=== $(date -u +'%F %T') UTC" >> "$BASE/out/send-live/bg.log"; chown fgs:fgs "$BASE/out/send-live/bg.log"

systemd-run --quiet --collect --unit=fgs-send-live -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=5 -p OOMScoreAdjust=900 -p MemoryMax=2200M -p RuntimeMaxSec=3000 -p UMask=0027 \
  -p StandardOutput="append:$BASE/out/send-live/bg.log" -p StandardError="append:$BASE/out/send-live/bg.log" \
  "$SVC_PY" -m parser.send_live_en --out-base "$BASE/out"
sleep 4
echo "проверка: $(systemctl is-active fgs-send-live || true)"
exit 0
