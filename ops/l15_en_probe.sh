#!/usr/bin/env bash
# Замер для английского L1.5: насколько слова ключей «сид не найден» близки к словам сида.
# Считает той же моделью векторов, что стоит в сервисе, но сервис не трогает: файлы модели только читает,
# свои итоги пишет в /opt/fgs/prefilter_en/out, сервис fgs-backend не перезапускается, его кеш векторов не меняется.
# На экран — только числа и отпечатки (ключи и слова не печатаются). Идёт с низким приоритетом, в один поток.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l15_en_probe.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python      # интерпретатор сервиса: в нём есть библиотека векторов; используем только на чтение
NEED_MB=2500
ALL_WORDS=1                          # 0 — только слова и ключи из ops/l15_en_want.json; N — ещё и все слова, встреченные ≥ N раз
ALL_BIGRAMS=2                        # то же для пар соседних слов
RUN_E5=0                             # 1 — считать и первой моделью (e5); замер 20.12 показал, что для английского она слова не различает
THREADS=1

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; ядер: $(nproc)"

sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
BUILD=$(sed -n 's/^L0_EN_BUILD = "\(.*\)"$/\1/p' filters/l0_filter_en.py | head -1)
echo "версия L0: $BUILD"

ENVV=""
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  ENVV=$(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^(SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR=' | tr '\n' ' ' || true)
fi
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " $ENVV" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV="$ENVV $V=$D"; break; fi
  done
done

install -d -o fgs -g fgs -m 750 "$BASE/out" "$BASE/out/l15_vec"
ITEMS=()

run_seed() {   # сид | прогоны через пробел
  local SEED="$1" RUNS="$2" SLUG ARGS="" r AVAIL OUT
  SLUG=$(echo "$SEED" | tr -c 'a-z0-9\n' '-' | cut -c1-40)
  OUT="$BASE/out/l15-$SLUG"
  ITEMS+=(--item "$SEED=$OUT")
  if [ -f "$OUT/summary.json" ] && grep -q "\"build\": \"$BUILD\"" "$OUT/summary.json" && [ -f "$OUT/result.jsonl.gz" ]; then
    echo "== $SLUG: итог L0 $BUILD уже есть"; return 0
  fi
  AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
  if [ "$AVAIL" -lt "$NEED_MB" ]; then echo "== $SLUG: мало свободной памяти (${AVAIL} МБ) — останов"; exit 1; fi
  for r in $RUNS; do ARGS="$ARGS --run $r"; done
  # shellcheck disable=SC2086
  sudo -u fgs -H env $ENVV bash -c "ulimit -v 3500000; exec nice -n 19 ionice -c3 timeout 900 '$BASE/venv/bin/python' -m parser.l0_run_en --seed \"$SEED\" $ARGS --geo geonamescache --out '$OUT'" \
    | grep -E '"(VALID|GREY|TRASH|grey_seed_not_found)"' | tr -d '\n ' | sed "s/^/== $SLUG: /; s/\$/\n/" \
    || { echo "$SLUG: прогон L0 завершился с ошибкой"; exit 1; }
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

echo "== список для замера =="
WANT=(--want ops/l15_en_want.json)
[ "$ALL_WORDS" -gt 0 ] && WANT+=(--all-words "$ALL_WORDS")
[ "$ALL_BIGRAMS" -gt 0 ] && WANT+=(--all-bigrams "$ALL_BIGRAMS")
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l15_probe_en "${ITEMS[@]}" "${WANT[@]}" --out "$BASE/out/l15_texts.json" \
  || { echo "сборщик списка завершился с ошибкой"; exit 1; }

AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
if [ "$AVAIL" -lt "$NEED_MB" ]; then echo "мало свободной памяти (${AVAIL} МБ) — векторы не считаю"; exit 1; fi
if [ "$RUN_E5" = "1" ]; then
echo "== близость =="
sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 HF_HUB_OFFLINE=1 nice -n 19 ionice -c3 timeout 2400 \
  "$SVC_PY" parser/l15_embed_en.py "$BASE/out/l15_texts.json" "$BASE/out/l15_vec" "$THREADS" 2>&1 \
  | grep -vE '^\[E5|Warning|warn' || echo "расчёт близости завершился с ошибкой"
fi

FREE_MB=$(df -Pm "$BASE" | awk 'NR==2 {print $4}')
echo "== близость, вторая модель (свободно на диске: ${FREE_MB} МБ) =="
if [ "${FREE_MB:-0}" -ge 2000 ]; then
  sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 nice -n 19 ionice -c3 timeout 2400 \
    "$SVC_PY" parser/l15_embed_en.py "$BASE/out/l15_texts.json" "$BASE/out/l15_vec" "$THREADS" minilm 2>&1 \
    | grep -vE 'Warning|warn|Fetching|%\|' || echo "расчёт близости второй моделью завершился с ошибкой"
else
  echo "мало места на диске — вторую модель не считаю"
fi

echo "сервис после: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; место: $(du -sh "$BASE" | cut -f1)"
