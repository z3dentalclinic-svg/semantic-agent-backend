#!/usr/bin/env bash
# Прогон английской цепочки «пре-фильтр → L0» на прогонах 13 сидов, которые лежат на сервере.
# Только читает файлы ключей; итог пишет в /opt/fgs/prefilter_en/out. На экран — только числа и отпечатки
# (ключи не печатаются). Сервис не трогает; идёт с низким приоритетом. Перед запуском: ops/l0_en_setup.sh
# L0 считается дважды: со справочником geonamescache (для сверки с локальным прогоном) и с общей гео-базой проекта.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
NEED_MB=2500
ONLY="${L0_EN_ONLY:-}"            # можно ограничить одним сидом (часть его названия)

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true)"

ENVV=""
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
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
GEO="geonamescache"
GBP=$(echo "$ENVV" | tr ' ' '\n' | grep '^GEOBASE_PATH=' | cut -d= -f2- || true)
[ -r "${GBP:-/var/data/geobase.sqlite}" ] && GEO="geonamescache,geobase"
echo "источники мест: $GEO"

STAMP=$(date -u +%Y%m%d-%H%M%S)
install -d -o fgs -g fgs -m 750 "$BASE/out"
cd "$BASE/src"

run_seed() {   # сид | прогоны через пробел
  local SEED="$1" RUNS="$2" SLUG ARGS="" r AVAIL
  if [ -n "$ONLY" ] && ! echo "$SEED" | grep -q "$ONLY"; then return 0; fi
  SLUG=$(echo "$SEED" | tr -c 'a-z0-9\n' '-' | cut -c1-40)
  AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
  if [ "$AVAIL" -lt "$NEED_MB" ]; then echo "== $SEED: мало свободной памяти (${AVAIL} МБ) — пропуск"; return 0; fi
  for r in $RUNS; do ARGS="$ARGS --run $r"; done
  echo "== $SEED =="
  # shellcheck disable=SC2086
  sudo -u fgs -H env $ENVV bash -c "ulimit -v 3500000; exec nice -n 19 ionice -c3 timeout 900 '$BASE/venv/bin/python' -m parser.l0_run_en --seed \"$SEED\" $ARGS --geo $GEO --out '$BASE/out/l0-$SLUG-$STAMP'" \
    | grep -E '"(build|prefilter_build|keys_parsed|keys_after_prefilter|VALID|GREY|TRASH|grey_seed_not_found|geo_keys|digest|source|names|seconds_prefilter|seconds_l0|peak_memory_mb|живой|спорный)"|"(geonamescache|geobase)": \{' \
    || echo "$SEED: прогон завершился с ошибкой"
}

run_seed "rtx 3060 price" "infix=20261208-233542-rtx-3060-price"
run_seed "is it worth getting solar panels" "suffix=20261206-192120-is-it-worth-getting-solar-panels prefix=20261207-025721-is-it-worth-getting-solar-panels infix=20261209-040846-is-it-worth-getting-solar-panels"
run_seed "how much does it cost to replace a boiler" "suffix=20261206-180443-how-much-does-it-cost-to-replace-a-boile prefix=20261207-015716-how-much-does-it-cost-to-replace-a-boile infix=20261209-012629-how-much-does-it-cost-to-replace-a-boile"
run_seed "can you take ibuprofen" "missed=20261209-115413-can-you-take-ibuprofen"
run_seed "import car from uk" "suffix=20261206-183549-import-car-from-uk prefix=20261207-022720-import-car-from-uk infix=20261209-025745-import-car-from-uk"
run_seed "what is a heat pump" "suffix=20261206-185848-what-is-a-heat-pump prefix=20261207-024222-what-is-a-heat-pump infix=20261209-032935-what-is-a-heat-pump"
run_seed "epson et 2850 driver download" "prefix=20261207-003837-epson-et-2850-driver-download infix=20261208-235701-epson-et-2850-driver-download missed=20261209-141004-epson-et-2850-driver-download"
run_seed "samsung galaxy s21 screen repair" "prefix=20261207-005402-samsung-galaxy-s21-screen-repair infix=20261209-000856-samsung-galaxy-s21-screen-repair missed=20261209-152603-samsung-galaxy-s21-screen-repair"
run_seed "car hire no deposit" "suffix=20261206-164042-car-hire-no-deposit prefix=20261207-010942-car-hire-no-deposit infix=20261209-002055-car-hire-no-deposit missed=20261209-171817-car-hire-no-deposit"
run_seed "best women's running shoes" "suffix=20261206-173341-best-women-s-running-shoes prefix=20261207-014114-best-women-s-running-shoes infix=20261209-005426-best-women-s-running-shoes missed=20261209-192030-best-women-s-running-shoes"
run_seed "solicitors london" "suffix=20261206-171026-solicitors-london prefix=20261207-012531-solicitors-london infix=20261209-004300-solicitors-london missed=20261209-183323-solicitors-london"
run_seed "mobile tyre fitting near me" "suffix=20261206-180908-mobile-tyre-fitting-near-me prefix=20261207-021222-mobile-tyre-fitting-near-me infix=20261209-022539-mobile-tyre-fitting-near-me missed=20261209-225653-mobile-tyre-fitting-near-me"
run_seed "iphone repair" "suffix=20261206-002709-iphone-repair prefix=20261206-223405-iphone-repair infix=20261208-205934-iphone-repair infix=20261208-220403-iphone-repair missed=20261209-073307-iphone-repair"

echo "итог лежит в: $BASE/out/l0-*-$STAMP-*"
echo "сервис после: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
