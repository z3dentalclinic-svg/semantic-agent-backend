#!/usr/bin/env bash
# Замер для английского L1.5 полной (не квантованной) моделью e5-large — для сравнения с MiniLM.
# Только слова, пары слов и ключи из ops/l15_en_want.json (разметка): полная модель медленнее, все слова ей не считаем.
# Файлы модели только читаются с диска; итог — в /opt/fgs/prefilter_en/out; сервис fgs-backend не трогается.
# На экран — только отпечатки и числа. Перед запуском нужен итог ops/l15_en_probe.sh (папки out/l15-*).
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=3500
THREADS=2
[ -x "$BASE/venv/bin/python" ] && [ -x "$SVC_PY" ] || { echo "нет установки"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
ITEMS=()
for SEED in "rtx 3060 price" "is it worth getting solar panels" "how much does it cost to replace a boiler" "can you take ibuprofen" \
            "import car from uk" "what is a heat pump" "epson et 2850 driver download" "samsung galaxy s21 screen repair" \
            "car hire no deposit" "best women's running shoes" "solicitors london" "mobile tyre fitting near me" "iphone repair"; do
  SLUG=$(echo "$SEED" | tr -c 'a-z0-9\n' '-' | cut -c1-40)
  [ -f "$BASE/out/l15-$SLUG/result.jsonl.gz" ] || { echo "нет итога L0 для $SLUG — сначала ops/l15_en_probe.sh"; exit 1; }
  ITEMS+=(--item "$SEED=$BASE/out/l15-$SLUG")
done
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l15_probe_en "${ITEMS[@]}" --want ops/l15_en_want.json --out "$BASE/out/l15_texts_want.json" | tail -1 \
  || { echo "сборщик списка завершился с ошибкой"; exit 1; }
AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
if [ "$AVAIL" -lt "$NEED_MB" ]; then echo "мало свободной памяти (${AVAIL} МБ) — не считаю"; exit 1; fi
echo "== близость, полная e5-large =="
sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 HF_HUB_OFFLINE=1 nice -n 19 ionice -c3 timeout 2400 \
  "$SVC_PY" parser/l15_embed_en.py "$BASE/out/l15_texts_want.json" "$BASE/out/l15_vec" "$THREADS" e5full 2>&1 \
  | grep -vE 'Warning|warn' || echo "расчёт завершился с ошибкой"
echo "сервис после: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
