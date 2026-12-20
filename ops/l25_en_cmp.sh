#!/usr/bin/env bash
# Сверка моделей для английского L2.5: gemini-3.1-flash-lite против gemini-3.5-flash-lite, русский исходник
# инструкции против английского перевода, ответ строкой против ответа по схеме (parser/l25_cmp_en.py).
# ПЛАТНЫЕ вызовы Gemini (выборка ~750 принятых ключей на вариант). Ничего не удаляет и не меняет: читает готовые
# результаты цепочки из /opt/fgs/prefilter_en/out, сервис fgs-backend не трогает и не перезапускает.
# Ключ Gemini процесс получает из настроек сервиса (EnvironmentFile); на экран он не выводится.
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
ONLY="H1,H2,H3,H4,H5"                   # имена вариантов через запятую (A…G4, H1,H2,H3,H4,H5); пусто — все
PARALLEL=1                              # 1 — выбранные варианты идут одновременно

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

ARGS="--out-base $BASE/out --want ops/l25_en_want.json --per-seed 25 --save $BASE/out/l25cmp"
[ -n "$ONLY" ] && ARGS="$ARGS --only $ONLY"
[ "$PARALLEL" = "1" ] && ARGS="$ARGS --parallel"
# shellcheck disable=SC2086
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=2400 \
  "$SVC_PY" -m parser.l25_cmp_en $ARGS 2>&1 | grep -vE '^\s*$' || echo "сверка завершилась с ошибкой"

echo "после: $(svc_state)"
