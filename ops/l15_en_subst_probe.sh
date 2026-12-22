#!/usr/bin/env bash
# Бесплатный замер: чем Google заменяет уточнение сида (parser/l15_subst_probe_en.py). Считает только готовые прогоны
# парсеров: без парсинга, без запросов к Google, без моделей. Ничего не меняет, сервис не трогает.
# На экран — числа, отпечатки фраз и фразы из списка, написанного вручную (ключи не печатаются).
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l15_en_subst_probe.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ, в подкачке $(awk '/VmSwap/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"; }
echo "до: $(svc_state)"

sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"

V1=$("$BASE/venv/bin/python" -c 'import sys; print("%d.%d" % sys.version_info[:2])')
V2=$("$SVC_PY" -c 'import sys; print("%d.%d" % sys.version_info[:2])')
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
echo "python: отдельная папка $V1, сервис $V2"
[ "$V1" = "$V2" ] || { echo "версии python разные — библиотеки отдельной папки интерпретатору сервиса не подойдут; останов"; exit 1; }

ENVV=""
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  ENVV=$(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^((SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR|GEOBASE_PATH)=' | tr '\n' ' ' || true)
fi
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " $ENVV" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV="$ENVV $V=$D"; break; fi
  done
done
case " $ENVV" in *" GEOBASE_PATH="*) ;; *) ENVV="$ENVV GEOBASE_PATH=/var/data/geobase.sqlite" ;; esac

echo "== замер =="
# shellcheck disable=SC2086
sudo -u fgs -H env $ENVV EN_EXTRA_SITE="$SITE" PYTHONDONTWRITEBYTECODE=1 bash -c "exec nice -n 19 ionice -c3 timeout 600 '$SVC_PY' -m parser.l15_subst_probe_en --conf ops/l15_en_subst_probe.json" 2>&1 \
  | grep -vE 'Warning|warn|^\s*$' || echo "замер завершился с ошибкой"
echo "после: $(svc_state)"
