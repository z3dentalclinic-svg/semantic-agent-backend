#!/usr/bin/env bash
# Замер для английского L1.5: видит ли модель векторов сервиса (MiniLM), что условие в ключе близко к уточнению сида
# («no credit card» ↔ «no deposit»), а место или другое слово — нет («kildare», «7 seater»).
# БЕСПЛАТНО: платные модели не вызываются. Сервис не трогает и не перезапускает: файлы модели только читает.
# На экран — числа и отпечатки ключей; целиком печатаются только фразы, написанные вручную (ops/l15_en_qual_want.json).
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l15_en_qual_probe.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python      # интерпретатор сервиса: в нём есть библиотека векторов; используем только на чтение
NEED_MB=2500
[ -d "$BASE/src" ] || { echo "нет установки"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
if [ "$AVAIL" -lt "$NEED_MB" ]; then echo "мало свободной памяти (${AVAIL} МБ) — останов"; exit 1; fi
install -d -o fgs -g fgs -m 750 "$BASE/out/l15_vec"
cd "$BASE/src" || exit 1
sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 nice -n 19 ionice -c3 timeout 300 \
  "$SVC_PY" parser/l15_qual_probe_en.py ops/l15_en_qual_want.json "$BASE/out" "$BASE/out/l15_vec" 2 2>&1 \
  | grep -vE 'Warning|warn|Fetching|%\|' || echo "замер завершился с ошибкой"
echo "сервис после: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
