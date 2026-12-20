#!/usr/bin/env bash
# Сравнение моделей векторов для английского L1.5: каждая модель считает одни и те же слова, пары слов и ключи
# разметки (ops/l15_en_want.json). Модели скачиваются в /opt/fgs/prefilter_en/out/l15_vec/models_any (не в папки
# сервиса), считаются по очереди отдельным процессом с низким приоритетом. Сервис fgs-backend не трогается.
# На экран — только отпечатки и числа. Перед запуском нужен итог ops/l15_en_probe_full.sh (out/l15_texts_want.json).
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SVC_PY=/opt/fgs/venv/bin/python
NEED_MB=3000
NEED_DISK_MB=15000
THREADS=2
MODELS="${L15_MODELS:-minilm-en minilm-para-en minilm-para-fp32 leaf-mt leaf-ir bekko-8m bekko-25m ogma-small gist-small bge-small-en e5-small granite-small-en granite-97m granite-en distilroberta-para mpnet-en mpnet-para-en mpnet-para gte-modernbert arctic-m2 harrier-270m elephant-small nomic-v2 gemma-300m gemma-2 mxbai-large arctic-l2 kalm-mini bge-m3 e5-instruct qwen3-0.6b}"
[ -x "$SVC_PY" ] && [ -x "$BASE/venv/bin/python" ] || { echo "нет установки"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; диск: $(df -Pm "$BASE" | awk 'NR==2 {print $4}') МБ"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
# список слов, пар слов и ключей по ops/l15_en_want.json (разметка Andrew и собственная разметка Claude)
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
# MiniLM сервиса — тем же способом, что в сервисе (fastembed)
sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 nice -n 19 ionice -c3 timeout 900 "$SVC_PY" parser/l15_embed_en.py "$BASE/out/l15_texts_want.json" "$BASE/out/l15_vec" 1 minilm 2>&1 \
  | grep -E '^(#S|[WBK])m |^l15_embed|^векторы|^ОШИБКА' || echo "#E minilm-service | нет вывода"
for M in $MODELS; do
  AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo); DISK=$(df -Pm "$BASE" | awk 'NR==2 {print $4}')
  if [ "$AVAIL" -lt "$NEED_MB" ] || [ "$DISK" -lt "$NEED_DISK_MB" ]; then echo "#E $M | мало памяти (${AVAIL} МБ) или диска (${DISK} МБ) — пропуск"; continue; fi
  sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 HF_HUB_DISABLE_PROGRESS_BARS=1 HF_HUB_DISABLE_TELEMETRY=1 TOKENIZERS_PARALLELISM=false \
    nice -n 19 ionice -c3 timeout 1200 "$SVC_PY" parser/l15_embed_any_en.py "$BASE/out/l15_texts_want.json" "$BASE/out/l15_vec" "$THREADS" "$M" 2>&1 \
    | grep -E '^(#[MTSE]|[WBK]@)' || echo "#E $M | нет вывода (остановлено по времени или упало)"
done
echo "сервис после: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; место: $(du -sh "$BASE" | cut -f1)"
