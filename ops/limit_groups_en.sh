#!/usr/bin/env bash
# Бесплатный запрос к планировщику Google (2 обращения): группы близких вариантов по годным ключам сида (parser/limit_groups_en.py).
# Сервис, парсеры, карта и фильтры не меняются. На экран — числа и зашифрованные строки. Запуск: Actions → «Server task» → ветка en-limit-research → ops/limit_groups_en.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-limit-research
SRC="$BASE/src_limit"
SVC_PY=/opt/fgs/venv/bin/python
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1); свободной памяти $(free_mb) МБ"
[ "$(free_mb)" -ge 2200 ] || { echo "мало свободной памяти — не запускаю"; exit 0; }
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
APP=$(systemctl show -p WorkingDirectory --value fgs-backend); [ -f "$APP/utils/keyword_planner.py" ] || APP=/opt/fgs/app
[ -f "$APP/utils/keyword_planner.py" ] || { echo "нет модуля планировщика"; exit 1; }
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=15 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax=2000M -p RuntimeMaxSec=1500 -p UMask=0027 \
  "$SVC_PY" -m parser.limit_groups_en --out-base "$BASE/out" --app "$APP" 2>&1 \
  | grep -vE 'Warning|warn|Fetching|%\||^\s*$' | cut -c1-3400 || echo "прогон завершился с ошибкой"
echo "после: свободной памяти $(free_mb) МБ"
exit 0
