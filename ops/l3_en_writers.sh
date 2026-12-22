#!/usr/bin/env bash
# Сверка моделей как авторов справки о сиде (parser/l3_writers_en.py): кто пишет справку лучше.
# Запрос справки и инструкция судьи не меняются — меняется только модель-автор.
# ПЛАТНЫЕ вызовы: OpenAI, Anthropic, Gemini, DeepSeek. Расход ограничен потолком BUDGET.
# Ничего не удаляет и не меняет, сервис не трогает. Ключи — из настроек сервиса, на экран не выводятся.
# На экран: справки (текст модели, без ключей парсинга), строки ответов 1/0, числа.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l3_en_writers.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# первый запуск 22.12.2026: 12 авторов, по 2 справки на 6 пробных сидов, судьи Hydrogen и Luna
# WRITERS="fable:low,opus:low,sonnet:medium,haiku:high,astra:low,sol:medium,terra:medium,luna:medium,neon:low,hydro:low,g38:medium,dspro:high"
# SAMPLES=2; JUDGES="hydro:low,luna:low"; PROBE="ops/l3_en_writers_probe.json"; WANT=""; BUDGET="2.60"
# второй запуск 22.12.2026, две части (восьмой параметр run_part — судьи; пусто — только справки):
#   А — три лучших автора и нынешний: ещё по 2 справки (третья и четвёртая) на те же пробные сиды;
#   Б — три лучших автора: по одной справке на 13 сидов размеченного датасета, судьи на 409 ключах датасета.
MAXSEC=200                              # после этого времени новые вызовы части не начинаются
[ -d "$BASE/src" ] || { echo "нет установки"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
run_part() {   # название, авторы, справок, первая справка, пробные ключи, датасет, потолок $
  echo "=== часть $1 ==="
  local ARGS=(--writers "$2" --samples "$3" --first-sample "$4" --judges "${8-hydro:low,luna:low}" --probe "$5" --budget "$7" --max-seconds "$MAXSEC" --out-base "$BASE/out")
  [ -n "$6" ] && ARGS+=(--want "$6")
  systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
    -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
    -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=300 \
    "$SVC_PY" -m parser.l3_writers_en "${ARGS[@]}" 2>&1 | grep -vE '^\s*$' || echo "часть $1 завершилась с ошибкой"
}
# run_part "А" "astra:low,hydro:low,sol:medium,g38:medium" 2 2 "ops/l3_en_writers_probe.json" "" "0.80"
# run_part "Б" "astra:low,hydro:low,sol:medium" 1 0 "" "ops/l3_en_want.json" "1.00"
# третий запуск 22.12.2026: только справки, без судей — насколько устойчива строка «Уточнения» у двух лучших авторов
#   (ещё по 2 справки на 13 сидов датасета; в части Б Astra назвала лишние уточнения «from» и «worth»)
run_part "В" "astra:low,hydro:low" 2 1 "" "ops/l3_en_want.json" "0.45" ""
echo "сервис: $(systemctl is-active fgs-backend || true)"
