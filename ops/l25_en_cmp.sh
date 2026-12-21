#!/usr/bin/env bash
# Сверка моделей для английского L2.5: gemini-3.1-flash-lite против gemini-3.5-flash-lite, русский исходник
# инструкции против английского перевода, ответ строкой против ответа по схеме (parser/l25_cmp_en.py).
# ПЛАТНЫЕ вызовы Gemini (выборка ~750 принятых ключей на вариант). Ничего не удаляет и не меняет: читает готовые
# результаты цепочки из /opt/fgs/prefilter_en/out, сервис fgs-backend не трогает и не перезапускает.
# Ключи Gemini и OpenAI процесс получает из настроек сервиса (EnvironmentFile); на экран они не выводятся.
# На экран — только числа, отпечатки и строки вердиктов (ключи не печатаются).
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l25_en_cmp.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# ONLY=""                               # первая сверка 20.12.2026: все 8 вариантов на уровне low
# ONLY="Cm,Ch"                          # вторая проверка 20.12.2026: 3.5 Flash-Lite на уровнях medium и high
# PARALLEL=1
# ONLY="E1,E2,E3"                       # третья проверка 20.12.2026: новая редакция инструкции на 3.5 low
# ONLY="F1,F2"                          # четвёртая проверка 20.12.2026: новая редакция на 3.1 low и 3.5 medium
# PARALLEL=0
# ONLY="G1,G2,G3"                       # пятая проверка 20.12.2026: перемешивание на 3.5 (два разных) и на 3.1
# ONLY="G4"                             # шестая проверка 20.12.2026: 3.1 со вторым перемешиванием
# ONLY="H1,H2,H3,H4,H5"                 # седьмая проверка 20.12.2026: редакция после консилиума
# восьмая проверка 21.12.2026: справка о сиде (K), справка о задаче (M), GPT-6 Luna low/medium на трёх инструкциях (Lu)
# ONLY="K1,K2,K3,K4,M1,M2,M3,M4,Lu1,Lu2,Lu3,Lu4,Lu5,Lu6"
# девятая проверка 21.12.2026: справка о сиде, написанная с принципами Andrew
# ONLY="N1,N2,N3,N4,Lu7,Lu8"
# десятая проверка 21.12.2026: оценка в процентах вместо 1/0 — 3.1 (S), 3.5 (T), Luna low (U), по три инструкции
# ONLY="S1,S2,S3,T1,T2,T3,U1,U2,U3"
# ONLY="U1,U2,U3"                       # повтор Luna: в первый раз OpenAI ответил 503 «перегружен»
# одиннадцатая проверка 21.12.2026 (Andrew: «ну давай»): схема «обновлённая + справка + оценка парсинга»
# на двух сидах целиком — все принятые ключи, 3.1 low
# ONLY="S3"
# двенадцатая проверка 21.12.2026: Luna в 16 потоков на тех же двух сидах целиком, справки те же, что у 3.1 утром
# ONLY="U4"
# тринадцатая проверка 21.12.2026: устойчивость Luna — другие соседи и точный повтор на двух сидах целиком,
# затем другие соседи на выборке 745 ключей (второй запуск ниже, ONLY2)
ONLY="U5,U6"
ONLY2="U7"                              # второй запуск: обычная выборка (без --all и --seeds); пусто — не нужен
SEEDS_ONLY="mobile-tyre-fitting-near-me|car-hire-no-deposit"   # короткие имена сидов через «|»; пусто — все
ALL_KEYS=1                              # 1 — все принятые ключи сида, без выборки
# PARALLEL=1
PARALLEL=0                              # 1 — выбранные варианты идут одновременно; 0 — по очереди (чистый замер времени)
WORKERS=5                               # сколько вариантов одновременно (0 — все сразу)

[ -d "$BASE/src" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"; }
echo "до: $(svc_state)"

sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"

HAS=нет
for F in /opt/fgs/.env /opt/fgs/server.env; do
  if [ -r "$F" ] && grep -qE '^GEMINI_API_KEY=' "$F"; then HAS=есть; fi
done
echo "ключ Gemini в настройках сервиса: $HAS"
[ "$HAS" = "есть" ] || { echo "останов"; exit 1; }
HASO=нет
for F in /opt/fgs/.env /opt/fgs/server.env; do
  if [ -r "$F" ] && grep -qE '^OPENAI_API_KEY=' "$F"; then HASO=есть; fi
done
echo "ключ OpenAI в настройках сервиса: $HASO (нужен только вариантам Luna; на экран не выводится)"

ARGS="--out-base $BASE/out --want ops/l25_en_want.json --per-seed 25 --save $BASE/out/l25cmp"
[ -n "$ONLY" ] && ARGS="$ARGS --only $ONLY"
[ "$PARALLEL" = "1" ] && ARGS="$ARGS --parallel"
[ "${WORKERS:-0}" != "0" ] && ARGS="$ARGS --workers $WORKERS"
[ "${ALL_KEYS:-0}" = "1" ] && ARGS="$ARGS --all"
[ -n "${SEEDS_ONLY:-}" ] && ARGS="$ARGS --seeds $SEEDS_ONLY"
# shellcheck disable=SC2086
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=2400 \
  "$SVC_PY" -m parser.l25_cmp_en $ARGS 2>&1 | grep -vE '^\s*$' || echo "сверка завершилась с ошибкой"

if [ -n "${ONLY2:-}" ]; then
  echo "--- второй запуск: выборка, варианты $ONLY2"
  ARGS2="--out-base $BASE/out --want ops/l25_en_want.json --per-seed 25 --save $BASE/out/l25cmp --only $ONLY2"
  # shellcheck disable=SC2086
  systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
    -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
    -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=2400 \
    "$SVC_PY" -m parser.l25_cmp_en $ARGS2 2>&1 | grep -vE '^\s*$' || echo "второй запуск завершился с ошибкой"
fi

echo "после: $(svc_state)"
