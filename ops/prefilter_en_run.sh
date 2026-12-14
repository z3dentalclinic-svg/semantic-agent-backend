#!/usr/bin/env bash
# Прогон английского пре-фильтра на прогонах iphone repair, которые лежат на сервере (те же 5 прогонов,
# на которых делалось исследование 13.12). Только читает файлы ключей; итог пишет в /opt/fgs/prefilter_en/out.
# На экран — только числа и отпечаток итога (ключи не печатаются). Сервис не трогает; идёт с низким приоритетом.
# Перед запуском нужна установка: ops/prefilter_en_setup.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SEED="iphone repair"
RUNS="suffix=20261206-002709-iphone-repair prefix=20261206-223405-iphone-repair infix=20261208-205934-iphone-repair infix=20261208-220403-iphone-repair missed=20261209-073307-iphone-repair"
NEED_MB=2500          # прогон занимает до 1,4 ГБ; при меньшем запасе свободной памяти не запускаемся

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/prefilter_en_setup.sh"; exit 1; }
AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
echo "свободной памяти: ${AVAIL} МБ; сервис: $(systemctl is-active fgs-backend || true)"
[ "$AVAIL" -ge "$NEED_MB" ] || { echo "мало свободной памяти (нужно ${NEED_MB} МБ) — прогон не запущен"; exit 1; }

# папки прогонов — те же, что у сервиса: берём у него только переменные *_EN_RUNS_DIR (если заданы)
ENVV=""
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  ENVV=$(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^(SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR=' | tr '\n' ' ' || true)
fi

# если у сервиса переменная не задана — он пишет в /var/data/<имя>, а без /var/data — в папку приложения
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " $ENVV" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV="$ENVV $V=$D"; break; fi
  done
done
echo "папки прогонов: $(echo "$ENVV" | tr ' ' '\n' | sed 's/=.*//' | tr '\n' ' ')"

ARGS=""
for r in $RUNS; do ARGS="$ARGS --run $r"; done
OUT="$BASE/out/iphone-repair-$(date -u +%Y%m%d-%H%M%S)"
install -d -o fgs -g fgs -m 750 "$BASE/out"
cd "$BASE/src"
for MODE in v1 baseline; do
  EXTRA=""; [ "$MODE" = "baseline" ] && EXTRA="--count-runs"
  echo "== режим $MODE =="
  # shellcheck disable=SC2086
  sudo -u fgs -H env $ENVV bash -c "ulimit -v 3500000; exec nice -n 19 ionice -c3 timeout 900 '$BASE/venv/bin/python' -m parser.prefilter_run_en --seed '$SEED' $ARGS --mode $MODE $EXTRA --out '$OUT-$MODE'" \
    || echo "режим $MODE: прогон завершился с ошибкой (код $?)"
done
echo "итог лежит в: $OUT-v1 и $OUT-baseline"
echo "сервис после прогона: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
