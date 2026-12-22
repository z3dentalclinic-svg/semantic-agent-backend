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
WRITERS="fable:low,opus:low,sonnet:medium,haiku:high,astra:low,sol:medium,terra:medium,luna:medium,neon:low,hydro:low,g38:medium,dspro:high"
SAMPLES=2
JUDGES="hydro:low,luna:low"
PROBE="ops/l3_en_writers_probe.json"
WANT=""                                 # размеченный датасет (ops/l3_en_want.json) — только для финалистов
CARDS_IN=""                             # готовые справки прошлого запуска
BUDGET="2.60"                           # потолок расхода на запуск, $
MAXSEC=330                              # после этого времени новые вызовы не начинаются
[ -d "$BASE/src" ] || { echo "нет установки"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
ARGS=(--writers "$WRITERS" --samples "$SAMPLES" --judges "$JUDGES" --probe "$PROBE" --budget "$BUDGET" --max-seconds "$MAXSEC" --out-base "$BASE/out")
[ -n "$WANT" ] && ARGS+=(--want "$WANT")
[ -n "$CARDS_IN" ] && ARGS+=(--cards-in "$CARDS_IN")
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=540 \
  "$SVC_PY" -m parser.l3_writers_en "${ARGS[@]}" 2>&1 | grep -vE '^\s*$' || echo "сверка завершилась с ошибкой"
echo "сервис: $(systemctl is-active fgs-backend || true)"
