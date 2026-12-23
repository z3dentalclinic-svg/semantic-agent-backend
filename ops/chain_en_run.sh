#!/usr/bin/env bash
# Английская цепочка целиком: пре-фильтр → L0 → L1.5 → L2 → L2.5 → L3 — на готовых прогонах парсеров (без парсинга).
# Что гнать, задаёт ops/chain_en_job.json (сиды, платные слои, потолок расхода); сиды и прогоны — ops/chain_en_seeds.json.
# Сервис fgs-backend не трогает и не перезапускает: код — из отдельной папки /opt/fgs/prefilter_en, данные парсинга, модель
# векторов и гео-базу только читает. Итог с ключами — в закрытой папке /opt/fgs/prefilter_en/out.
# Ключи OpenAI и Gemini процесс получает из настроек сервиса (EnvironmentFile); на экран они не выводятся.
# На экран — только числа, отпечатки, буквы решений, оценки и текст справки о сиде (ключи не печатаются).
# Процесс ограничен по памяти и времени: при нехватке памяти останавливается он, а не сервис.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/chain_en_run.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# NEED_MB=3000                # до 23.12, 08:25 — неполные наборы прогонов
# MEM_MAX=3800M
NEED_MB=5000                  # полные наборы: у samsung 0,5 млн сырых ключей
MEM_MAX=4600M
TIME_MAX=410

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

if grep -q '"only_export": true' ops/chain_en_job.json; then echo "только выгрузка готового итога"; else      # 23.12.2026, 08:40
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=15 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax="$MEM_MAX" -p RuntimeMaxSec="$TIME_MAX" -p UMask=0027 \
  "$SVC_PY" -m parser.chain_run_en --out-base "$BASE/out" 2>&1 \
  | grep -vE 'Warning|warn|Fetching|%\||^\s*$' || echo "прогон завершился с ошибкой"
fi

# 23.12.2026, 08:25 — выгрузка итога для Andrew: зашифрованные строки (#E…), прочитать их можно только закрытым ключом (parser/export_en.py)
if grep -q '"export": true' ops/chain_en_job.json; then
  systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
    -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
    -p Nice=15 -p IOSchedulingClass=idle -p OOMScoreAdjust=900 -p MemoryMax="$MEM_MAX" -p RuntimeMaxSec=150 -p UMask=0027 \
    "$SVC_PY" -m parser.export_en --out-base "$BASE/out" 2>&1 | grep -E '^(==|   |#E|[A-Za-z.]*Error|Traceback)' || echo "выгрузка завершилась с ошибкой"
fi

echo "после: $(svc_state); место папки итогов: $(du -sh "$BASE/out" | cut -f1)"
exit 0
