#!/usr/bin/env bash
# Частота ключей по планировщику Google (parser/planner_en.py): ключи, которых коснулась правка L2.5, и выборка годных для сравнения.
# Сервис fgs-backend не трогает и не перезапускает: модуль планировщика и настройки сервиса только читаются. Запросы к Google бесплатны.
# На экран — только числа; ключи с частотой — зашифрованной выгрузкой.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/planner_en_run.sh
# 01.01.2027: копия ops/planner_en_run.sh для новых сидов — код из ветки en-research-new в отдельной папке src_ext (папку src ветки en-prefilter не трогает).
# 02.01.2027: сравнение с внешней выгрузкой по уникальным запросам — группы близких формулировок от планировщика (parser/groups_en.py, задание ops/groups_en_job.json). Состав групп — в журнал только зашифрованным (строки #GK, #GD).
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-research-new
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=1500
MEM_MAX=1200M
TIME_MAX=410

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(free_mb) МБ"; }
echo "до: $(svc_state)"
[ "$(free_mb)" -ge "$NEED_MB" ] || { echo "мало свободной памяти — останов"; exit 1; }

[ -d "$BASE/src_ext/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" https://github.com/z3dentalclinic-svg/semantic-agent-backend "$BASE/src_ext" || { echo "не удалось получить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src_ext" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src_ext" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src_ext" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src_ext" || exit 1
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
APP=$(systemctl show -p WorkingDirectory --value fgs-backend); [ -f "$APP/utils/keyword_planner.py" ] || APP=/opt/fgs/app
[ -f "$APP/utils/keyword_planner.py" ] || { echo "нет модуля планировщика"; exit 1; }
install -d -o fgs -g fgs -m 750 "$BASE/out"

systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src_ext" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=15 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax="$MEM_MAX" -p RuntimeMaxSec="$TIME_MAX" -p UMask=0027 \
  "$SVC_PY" -m parser.groups_en --out-base "$BASE/out" --app "$APP" 2>&1 \
  | grep -vE 'Warning|warn|Fetching|%\||^\s*$' || echo "прогон завершился с ошибкой"

echo "после: $(svc_state); место папки итогов: $(du -sh "$BASE/out" | cut -f1)"
exit 0
