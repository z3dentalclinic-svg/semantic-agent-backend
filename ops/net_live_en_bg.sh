#!/usr/bin/env bash
# Живые тесты пропускной способности (parser/net_live_en.py, задание ops/net_live_en_job.json). Отдельный запуск: карты, парсеры и сервис
# fgs-backend не меняются и не перезапускаются. Платных запросов нет. Рискованные тесты — только на шести адресах тестовой группы (правило в коде).
# h2 (для проверки HTTP/2) ставится в отдельную папку опытов, окружение сервиса не меняется. На экран — только числа.
# Вариант в фоне: задание ops/net_live_en_bg.json (проба восстановления раз в 5 минут), вывод — в out/net-live/bg.log; читать — ops/net_live_en_log.sh.
# Не держит очередь Actions; сам заканчивается не позже чем через два часа.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/net_live_en_bg.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=2000
MEM_MAX=2200M
TIME_MAX=2580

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
NET_SITE="$BASE/net_site"
if [ ! -d "$NET_SITE/h2" ]; then
  install -d -o fgs -g fgs -m 750 "$NET_SITE"
  sudo -u fgs -H env HOME=/opt/fgs/home "$BASE/venv/bin/python" -m pip install --quiet --disable-pip-version-check --no-cache-dir --target "$NET_SITE" 'h2>=4,<5' >/dev/null 2>&1 && echo "h2 поставлен в папку опытов" || echo "h2 не поставился — HTTP/2 не проверяется"
fi

install -d -o fgs -g fgs -m 750 "$BASE/out/net-live"
if systemctl is-active --quiet fgs-net-bg; then echo "фоновая проба уже идёт"; exit 0; fi
systemd-run --quiet --collect --unit=fgs-net-bg -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" -E NET_EXTRA_SITE="$NET_SITE" "${ENVV[@]}" \
  -p Nice=15 -p OOMScoreAdjust=900 -p MemoryMax=900M -p RuntimeMaxSec=7200 -p UMask=0027 \
  -p StandardOutput="append:$BASE/out/net-live/bg.log" -p StandardError="append:$BASE/out/net-live/bg.log" \
  "$SVC_PY" -m parser.net_live_en --out-base "$BASE/out" --job net_live_en_bg.json
sleep 3
echo "фоновая проба: $(systemctl is-active fgs-net-bg || true)"
exit 0
