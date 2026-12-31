#!/usr/bin/env bash
# Перезапуск скрипта исследования новых сидов с обновлённым кодом ветки en-research-new. Очереди парсеров НЕ останавливаются: идущий прогон сервис
# ведёт сам, новый экземпляр скрипта его подхватывает (parser/research_new_en.py 0.2), готовые прогоны не повторяются. Сервис не трогается.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_research"
systemctl stop fgs-research-new 2>/dev/null && echo "прежний экземпляр остановлен" || echo "прежний экземпляр не шёл"
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-research-new || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
bash "$SRC/ops/research_new_en_bg.sh"
