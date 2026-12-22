#!/usr/bin/env bash
# Английская цепочка «пре-фильтр → L0 → L1.5 → L2» на готовых прогонах парсеров (без парсинга, без запросов к Google).
# Сервис не трогает: код берёт из отдельной папки /opt/fgs/prefilter_en, модель векторов и гео-базу только читает,
# итог пишет в /opt/fgs/prefilter_en/out, сервис fgs-backend не перезапускается.
# На экран — только числа, отпечатки и буквы решений (ключи не печатаются). Идёт с низким приоритетом.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l2_en_run.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python      # интерпретатор сервиса: в нём есть библиотека векторов; используем только на чтение
NEED_MB=2000
# ONLY=""                               # какие сиды гнать (до 22.12.2026: все 13)
# ONLY="car hire no deposit|mobile tyre fitting near me|best women's running shoes"   # 22.12.2026: L1.5 0.6 — сиды, где у справки есть уточнения (три сида за запуск — 6,5 минуты, много)
# ONLY="car hire no deposit|mobile tyre fitting near me"   # 22.12.2026, границы 0,43 / 0,60: два сида, по которым дальше идёт L2.5
# ONLY="best women's running shoes"                        # 22.12.2026, границы 0,43 / 0,60: третий сид с уточнениями
# ONLY="car hire no deposit|mobile tyre fitting near me"   # 22.12.2026, вечер: L1.5 0.7 + L2 0.5 — ключ без условия режет L2, если хвост не частый
# ONLY="best women's running shoes"                        # 22.12.2026, вечер: L1.5 0.7 + L2 0.5 — третий сид с уточнениями
ONLY="car hire no deposit|best women's running shoes"     # 22.12.2026, ночь: L1.5 0.9 — пометку «то же условие» подтверждают данные парсинга
QUALS="ops/l15_en_seed_quals.json"      # уточнения сидов из справок (правило L1.5 0.6); пусто — без них, как раньше
# OUTTAG="l2q"                          # итог пишется в out/l2q-<сид>-<места>: прежние итоги out/l2-… не перезаписываются (по ним идут сверки L2.5 и L3)
# OUTTAG="l2f"                          # 22.12.2026, вечер: итог L1.5 0.7 + L2 0.5 — в out/l2f-…; итоги out/l2-… (0.5) и out/l2q-… (0.6) остаются
OUTTAG="l2g"                            # 22.12.2026, ночь: итог L1.5 0.9 — в out/l2g-…; прежние итоги остаются
: "${ONLY_NOTE:=}"                      # какие сиды гнать: список через «|» (например "iphone repair|solicitors london"); пусто — все 13
GEOS="mixed"                             # источник мест: mixed — места из geonamescache (как в выверенном L0), страны мест из общей гео-базы

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ, в подкачке $(awk '/VmSwap/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"; }
echo "до: $(svc_state)"

sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"

echo "== самопроверки =="
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.prefilter_selftest_en | tail -1
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l0_selftest_en | tail -1
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l15_selftest_en 2>&1 | grep -v "модель векторов недоступна" | tail -1
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l2_selftest_en | tail -1 || { echo "самопроверка L2 не прошла — останов"; exit 1; }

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
install -d -o fgs -g fgs -m 750 "$BASE/out"

run_seed() {   # сид | прогоны через пробел
  local SEED="$1" RUNS="$2" SLUG ARGS="" r AVAIL OUT G
  if [ -n "$ONLY" ]; then case "|$ONLY|" in *"|$SEED|"*) ;; *) return 0 ;; esac; fi
  SLUG=$(echo "$SEED" | tr -c 'a-z0-9\n' '-' | cut -c1-40)
  for r in $RUNS; do ARGS="$ARGS --run $r"; done
  for G in $GEOS; do
    AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
    if [ "$AVAIL" -lt "$NEED_MB" ]; then echo "== $SLUG: мало свободной памяти (${AVAIL} МБ) — останов"; exit 1; fi
    # OUT="$BASE/out/l2-$SLUG-$G"                                                            (до 22.12.2026)
    OUT="$BASE/out/${OUTTAG:-l2}-$SLUG-$G"
    echo "== $SLUG | места: $G =="
    # shellcheck disable=SC2086
    sudo -u fgs -H env $ENVV EN_EXTRA_SITE="$SITE" PYTHONDONTWRITEBYTECODE=1 bash -c "exec nice -n 19 ionice -c3 timeout 1500 '$SVC_PY' -m parser.l2_run_en --seed \"$SEED\" $ARGS --geo $G --out '$OUT' --codes ${QUALS:+--seed-quals $QUALS --cond-diag}" 2>&1 \
      | grep -vE 'Warning|warn|Fetching|%\||^\s*$' || { echo "$SLUG ($G): прогон завершился с ошибкой"; exit 1; }
  done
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

echo "после: $(svc_state); место отдельной папки: $(du -sh "$BASE" | cut -f1)"
