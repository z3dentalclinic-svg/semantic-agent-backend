#!/usr/bin/env bash
# Внешние ключи (выгрузка с частотой + планировщик) через цепочку фильтров EN (parser/ext_chain_en.py). Платно: слои L2.5 и L3 на новых
# ключах, потолок — в ops/ext_chain_en_job.json. Сервис, парсеры, фильтры не меняются. На экран — только числа (строки с выгрузкой
# ключей, даже зашифрованной, в журнал не идут). Запуск: Actions → «Server task» → ветка en-research-new → ops/ext_chain_en.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_ext"
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=2500
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch en-research-new https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-research-new && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1); свободной памяти $(free_mb) МБ"
# не пересекаться с фильтрами очередного сида исследования и не стартовать без памяти: ждём до 15 минут
for i in $(seq 1 30); do
  BUSY=$(pgrep -f "parser.chain_run_en" | wc -l)
  if [ "$BUSY" = "0" ] && [ "$(free_mb)" -ge "$NEED_MB" ]; then break; fi
  [ "$i" = "30" ] && { echo "не дождался: идёт другая цепочка ($BUSY) или мало памяти ($(free_mb) МБ) — не запущено"; exit 1; }
  sleep 30
done
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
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
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=15 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax=3800M -p RuntimeMaxSec=1500 -p UMask=0027 \
  "$SVC_PY" -m parser.ext_chain_en --out-base "$BASE/out" 2>&1 \
  | grep -vE '^#E[KDE] |Warning|warn|Fetching|%\||^\s*$' | cut -c1-600 || echo "прогон завершился с ошибкой"
echo "после: свободной памяти $(free_mb) МБ"
exit 0
