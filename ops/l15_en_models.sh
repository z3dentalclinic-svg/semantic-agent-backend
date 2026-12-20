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
MODELS="${L15_MODELS:-minilm-en leaf-mt bekko-25m granite-97m mpnet-en mpnet-para gte-mb arctic-m2 gemma-300m gemma-2 e5-instruct bge-m3 qwen3-0.6b}"
[ -x "$SVC_PY" ] && [ -f "$BASE/out/l15_texts_want.json" ] || { echo "нет установки или списка — сначала ops/l15_en_probe_full.sh"; exit 1; }
echo "сервис до: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; диск: $(df -Pm "$BASE" | awk 'NR==2 {print $4}') МБ"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
for M in $MODELS; do
  AVAIL=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo); DISK=$(df -Pm "$BASE" | awk 'NR==2 {print $4}')
  if [ "$AVAIL" -lt "$NEED_MB" ] || [ "$DISK" -lt "$NEED_DISK_MB" ]; then echo "#E $M | мало памяти (${AVAIL} МБ) или диска (${DISK} МБ) — пропуск"; continue; fi
  sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 HF_HUB_DISABLE_PROGRESS_BARS=1 HF_HUB_DISABLE_TELEMETRY=1 TOKENIZERS_PARALLELISM=false \
    nice -n 19 ionice -c3 timeout 1200 "$SVC_PY" parser/l15_embed_any_en.py "$BASE/out/l15_texts_want.json" "$BASE/out/l15_vec" "$THREADS" "$M" 2>&1 \
    | grep -E '^(#[MTSE]|[WBK]@)' || echo "#E $M | нет вывода (остановлено по времени или упало)"
done
echo "сервис после: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; место: $(du -sh "$BASE" | cut -f1)"
