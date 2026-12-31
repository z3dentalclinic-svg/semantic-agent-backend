#!/usr/bin/env bash
# Форма предела запросов с адреса: чтение журналов сделанных прогонов (parser/net_limits_en.py), запросов нет. Отдельный запуск: карты,
# парсеры и сервис fgs-backend не меняются и не перезапускаются; прежние прогоны только читаются. Платных запросов нет.
# На экран — только числа; ключи — зашифрованной выгрузкой.
# Вариант в фоне: раздел M (возраст клиента и число его запросов к отказу); вывод — out/net-live/limits.log, читать — ops/net_live_en_log.sh. Очередь Actions не держит.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/net_limits_en_bg.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=2500
MEM_MAX=2200M
TIME_MAX=3300

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(free_mb) МБ"; }
echo "до: $(svc_state)"
[ "$(free_mb)" -ge "$NEED_MB" ] || { echo "мало свободной памяти — останов"; exit 1; }

sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src" || exit 1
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
case " ${ENVV[*]:-}" in *" GEOBASE_PATH="*) ;; *) ENVV+=(-E "GEOBASE_PATH=/var/data/geobase.sqlite") ;; esac
install -d -o fgs -g fgs -m 750 "$BASE/out"

install -d -o fgs -g fgs -m 750 "$BASE/out/net-live"
if systemctl is-active --quiet fgs-net-limits; then echo "разбор уже идёт"; exit 0; fi
rm -f "$BASE/out/net-live/limits.log"
systemd-run --quiet --collect --unit=fgs-net-limits -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=19 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax="$MEM_MAX" -p RuntimeMaxSec=1800 -p UMask=0027 \
  -p StandardOutput="append:$BASE/out/net-live/limits.log" -p StandardError="append:$BASE/out/net-live/limits.log" \
  "$SVC_PY" -m parser.net_limits_en --out-base "$BASE/out" --parts hm
sleep 2; echo "разбор журналов: $(systemctl is-active fgs-net-limits || true)"
exit 0
