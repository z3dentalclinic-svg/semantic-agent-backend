#!/usr/bin/env bash
# Проверка слоя 2.5 английской цепочки версии 0.2 (filters/l2_5_filter_en.py) на двух сидах целиком:
# справка о сиде (с фильтра 0.6 — GPT-6.3 Astra, до него Gemini; один вызов на сид) + судья GPT-6 Luna (один прогон, 32 потока) + оценка парсинга → три корзины.
# ПЛАТНЫЕ вызовы (около 4 центов на два сида). Ничего не удаляет и не меняет: читает готовые результаты цепочки
# из /opt/fgs/prefilter_en/out, сервис fgs-backend не трогает и не перезапускает.
# Ключи Gemini и OpenAI процесс получает из настроек сервиса (EnvironmentFile); на экран они не выводятся.
# На экран — только числа, отпечатки, буквы корзин и оценки (ключи не печатаются).
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l25_en_run.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# FIXED=""                             # первый прогон 21.12.2026: справки пишет сильная модель, как в работе
# FIXED="m"                             # контрольный прогон: утренние справки со стенда — сверка корзин со стендом
FIXED=""
# третий прогон 21.12.2026 (фильтр 0.3, строка «Не сужай SEED…»): по 5 справок на сид, судья — только на шинах
# CARD_SAMPLES=5                        # сколько справок написать на каждый сид; 0 — одна, как в работе
# JUDGE_SEEDS="mobile-tyre-fitting-near-me"   # судья только на этих сидах (через «|»); пусто — на всех
# четвёртый прогон 21.12.2026 (фильтр 0.4, строка про уточнение SEED): по 5 справок на сид, судья на обоих сидах
# JUDGE_SEEDS=""
# пятый прогон 21.12.2026: пробная редакция строки про уточнение (q2), по 5 справок на сид, судья только на шинах
# JUDGE_SEEDS="mobile-tyre-fitting-near-me"
# CARD_VARIANT="q2"                     # пробная редакция запроса справки (parser/l25_run_en.py, CARD_VARIANTS); пусто — запрос фильтра
CARD_VARIANT=""
# SCORES="ops/l25_en_fscores.json"      # файл оценок парсинга
# ONLY_SCORED=0                         # 1 — только ключи из файла оценок (выборка)
# шестой прогон 21.12.2026: проверка на регрессии — размеченная выборка 745 ключей по 13 сидам, редакция q2, по одной справке на сид
# CARD_SAMPLES=0
# JUDGE_SEEDS=""
# SCORES="ops/l25_en_fscores_sample.json"
# ONLY_SCORED=1
# седьмой прогон 21.12.2026 (фильтр 0.5): устойчивость слов-уточнений — по 3 справки на каждый из 13 сидов, судья не запускается
# CARD_SAMPLES=3
# JUDGE_SEEDS="none"
# восьмой прогон 21.12.2026 (фильтр 0.5): два сида целиком, по одной справке, как в работе
# девятый прогон 22.12.2026 (фильтр 0.6): то же, автор справки — GPT-6.3 Astra вместо Gemini 3.8 Flash (настройки те же)
# десятый прогон 22.12.2026 (фильтр 0.7, L1.5 0.6): ключи берутся из итогов новой цепочки out/l2q-… (уточнения сида из справки)
L2TAG="l2q"                           # l2 — прежние итоги цепочки, l2q — цепочка с L1.5 0.6
SCORES="ops/l25_en_fscores.json"
ONLY_SCORED=0
CARD_SAMPLES=0
JUDGE_SEEDS=""

[ -d "$BASE/src" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"; }
echo "до: $(svc_state)"

sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"

for NAME in GEMINI_API_KEY OPENAI_API_KEY; do
  HAS=нет
  for F in /opt/fgs/.env /opt/fgs/server.env; do
    if [ -r "$F" ] && grep -qE "^${NAME}=" "$F"; then HAS=есть; fi
  done
  echo "$NAME в настройках сервиса: $HAS (на экран не выводится)"
  [ "$HAS" = "есть" ] || { echo "останов"; exit 1; }
done

echo "--- самопроверка (без сети)"
cd "$BASE/src" || exit 1
sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 "$SVC_PY" -m parser.l25_selftest_en 2>&1 | tail -3 || { echo "самопроверка не прошла — останов"; exit 1; }

echo "--- прогон"
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=900 \
  "$SVC_PY" -m parser.l25_run_en --out-base "$BASE/out" --scores "${SCORES:-ops/l25_en_fscores.json}" --l2-tag "${L2TAG:-l2}" --save "$BASE/out/l25cmp" ${FIXED:+--fixed-cards "$FIXED"} \
  $( [ "${CARD_SAMPLES:-0}" != "0" ] && echo "--card-samples $CARD_SAMPLES" ) ${JUDGE_SEEDS:+--judge-seeds "$JUDGE_SEEDS"} ${CARD_VARIANT:+--card-variant "$CARD_VARIANT"} \
  $( [ "${ONLY_SCORED:-0}" = "1" ] && echo "--only-scored" ) 2>&1 \
  | grep -vE '^\s*$' || echo "прогон завершился с ошибкой"

echo "после: $(svc_state)"
