#!/usr/bin/env bash
# Исследовательские прогоны EN-парсеров на пяти новых сидах (Великобритания, Лондон) и сразу фильтры — в фоне (parser/research_new_en.py).
# Andrew 31.12.2026, 22:28–22:55: прогнать новые сиды на нынешних ресерч-парсерах, каждый готовый сид сразу отправлять в фильтры (платная часть
# разрешена заранее), показывать этап парсинга. Парсеры запускаются обычными очередями рабочего сервиса; код и сервис не меняются и не перезапускаются.
# Очередь Actions не держит; состояние — ops/research_new_en_status.sh, остановка — ops/research_new_en_stop.sh. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-research-new → ops/research_new_en_bg.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-research-new
SRC="$BASE/src_research"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-research-new

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(free_mb) МБ; ядер $(nproc)"
if systemctl is-active --quiet $UNIT; then echo "исследование уже идёт — второй раз не запускаю"; exit 0; fi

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
case " ${ENVV[*]:-}" in *" GEOBASE_PATH="*) ;; *) ENVV+=(-E "GEOBASE_PATH=/var/data/geobase.sqlite") ;; esac
install -d -o fgs -g fgs -m 750 "$BASE/out" "$BASE/out/research-new"
echo "=== $(date -u +'%F %T') UTC запуск" >> "$BASE/out/research-new/bg.log"; chown fgs:fgs "$BASE/out/research-new/bg.log"

# память: цепочке фильтров нужно до 4,6 ГБ; при нехватке ядро останавливает цепочку, а не сервис и не сам скрипт (OOMPolicy=continue)
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=5 -p OOMScoreAdjust=900 -p MemoryMax=4700M -p OOMPolicy=continue -p RuntimeMaxSec=86400 -p UMask=0027 \
  -p StandardOutput="append:$BASE/out/research-new/bg.log" -p StandardError="append:$BASE/out/research-new/bg.log" \
  "$SVC_PY" -m parser.research_new_en --out-base "$BASE/out" || { echo "не удалось запустить"; exit 1; }
sleep 20
echo "запущено: $(systemctl is-active $UNIT || true)"
tail -n 6 "$BASE/out/research-new/bg.log" | cut -c1-220
exit 0
