#!/usr/bin/env bash
# Тестовый английский парсер (parser/test_parser_en.py: карта + общая отправка) на сидах из ops/test_parser_en_job.json — в фоне.
# v0.2 (Andrew 02.01.2027, 12:53): у каждого прогона в задании своя карта («новая» — 4 000 запросов, «старая» — 3 000), страна и город.
# Отдельный процесс из отдельной папки кода (ветка en-test-parsers): сервис fgs-backend не меняется и не перезапускается, исследовательские парсеры не трогаются.
# Пул адресов один: пока идёт исследование (fgs-research-new) или прогон EN-парсеров сервиса, тест НЕ запускается.
# Итог — out/test-parser/<прогон>/ (found, trace, summary), журнал — out/test-parser/bg.log; читать — ops/test_parser_en_log.sh. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-test-parsers → ops/test_parser_en_bg.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-test-parsers
SRC="$BASE/src_test"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-test-parser

[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); свободной памяти $(free_mb) МБ"
if systemctl is-active --quiet $UNIT; then echo "тест уже идёт"; exit 0; fi
if systemctl is-active --quiet fgs-research-new; then echo "идёт исследование новых сидов — пул один, тест НЕ запущен"; exit 0; fi
for U in fgs-limit-mix fgs-map-check; do                       # 0.2: живые проверки карты берут тот же пул
  if systemctl is-active --quiet $U; then echo "идёт $U — пул один, тест НЕ запущен"; exit 0; fi
done
KEY=$(grep -m1 '^ACCESS_OWNER_KEY=' /opt/fgs/.env | cut -d= -f2-)
for p in suffix prefix infix missed; do
  s=$(curl -s -m 15 -H "Authorization: Bearer $KEY" "http://127.0.0.1:8000/api/${p}-map-en/batch/status" | $SVC_PY -c 'import json,sys
try:
    d=json.load(sys.stdin); print("занят" if (d.get("status") == "running" or d.get("run")) else "свободен")
except Exception: print("свободен")' 2>/dev/null || echo "свободен")
  [ "$s" = "занят" ] && { echo "идёт прогон EN-парсера $p в сервисе — пул один, тест НЕ запущен"; exit 0; }
done
# [ "$(free_mb)" -ge 1200 ] || { echo "мало свободной памяти — останов"; exit 1; }        (0.1)
[ "$(free_mb)" -ge 1500 ] || { echo "мало свободной памяти — останов"; exit 1; }

URL=$(sudo -u fgs -H git -C "$BASE/src" remote get-url origin)
if [ ! -d "$SRC/.git" ]; then
  sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" "$URL" "$SRC" || { echo "не удалось скачать код"; exit 1; }
fi
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])' 2>/dev/null || echo "")
# 0.1: сиды, страна, город и лимит были одни на всё задание и передавались строкой
# ARGS=$($SVC_PY - "$SRC/ops/test_parser_en_job.json" <<'PY'
# import json, shlex, sys
# j = json.load(open(sys.argv[1], encoding='utf-8'))
# print(' '.join(shlex.quote(str(x)) for x in ['--seeds', '|'.join(j['seeds']), '--country', j.get('country', 'gb'), '--language', j.get('language', 'en'),
#                                               '--city', j.get('city', 'London'), '--limit', j.get('limit', 3000), '--pause', j.get('pause', 0)]))
# PY
# )
install -d -o fgs -g fgs -m 750 "$BASE/out" "$BASE/out/test-parser"
install -d -o fgs -g fgs -m 770 /var/data/en_send_pool
echo "=== $(date -u +'%F %T') UTC запуск" >> "$BASE/out/test-parser/bg.log"; chown fgs:fgs "$BASE/out/test-parser/bg.log"

# eval "set -- $ARGS"        (0.1)
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=0 -p OOMScoreAdjust=900 -p MemoryMax=2800M -p RuntimeMaxSec=5400 -p UMask=0027 \
  -p StandardOutput="append:$BASE/out/test-parser/bg.log" -p StandardError="append:$BASE/out/test-parser/bg.log" \
  "$SVC_PY" -m parser.test_parser_en --out-base "$BASE/out" --job "$SRC/ops/test_parser_en_job.json" || { echo "не удалось запустить"; exit 1; }
sleep 45
echo "состояние: $(systemctl is-active $UNIT || true)"
tail -n 8 "$BASE/out/test-parser/bg.log" | cut -c1-400
exit 0
