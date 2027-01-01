#!/usr/bin/env bash
# Только чтение: печатает готовые зашифрованные файлы выгрузки (out/map-rebuild/*.sealed), имена — в ops/map_data_en_print.txt. Открыть их можно только закрытым ключом.
set -uo pipefail
D=/opt/fgs/prefilter_en/out/map-rebuild
SRC=/opt/fgs/prefilter_en/src_map
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-map-rebuild || { echo "не удалось обновить список"; exit 1; }
for N in $(sudo -u fgs -H git -C "$SRC" show FETCH_HEAD:ops/map_data_en_print.txt | grep -E '^[A-Za-z0-9_-]+$'); do
  [ -f "$D/$N.sealed" ] && cat "$D/$N.sealed" || echo "нет файла $N"
done
exit 0
