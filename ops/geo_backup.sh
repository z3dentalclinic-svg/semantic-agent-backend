#!/usr/bin/env bash
# Бекап текущей гео-базы перед переходом на общую гео-базу (только копии, работу сервиса не меняет).
# Что сохраняется: /var/data/geo.sqlite (GeoNames для geo_garbage), districts.json и прочие гео-файлы
# приложения, папка geo/, пакет geonamescache (из него строятся индексы батч-фильтра и L0) и версии.
# Откат: скопировать файлы обратно (README внутри папки).
set -uo pipefail
D=/var/data/geo_backup_2026-12-13
if [ -f "$D/SHA256SUMS" ]; then echo "бекап уже есть:"; ls -la "$D"; exit 0; fi
mkdir -p "$D/app"
cp -a /var/data/geo.sqlite "$D/geo.sqlite"
cp -a /opt/fgs/app/districts.json "/opt/fgs/app/cis_extended_cities..json" /opt/fgs/app/brands.json /opt/fgs/app/retailers.json "$D/app/" 2>/dev/null
cp -a /opt/fgs/app/geo "$D/app/geo"
cp -a /opt/fgs/app/utils/geo_uule.json /opt/fgs/app/utils/geo_uule.py "$D/app/" 2>/dev/null
GNC=$(/opt/fgs/venv/bin/python -c "import geonamescache, os; print(os.path.dirname(geonamescache.__file__))" 2>/dev/null)
[ -n "$GNC" ] && cp -a "$GNC" "$D/geonamescache_pkg"
{ echo "дата: $(date -u +%FT%TZ)"; /opt/fgs/venv/bin/pip freeze 2>/dev/null | grep -iE "geonamescache|pymorphy"; } > "$D/versions.txt"
cat > "$D/README.txt" <<'TXT'
Бекап гео-данных до общей гео-базы (13.12.2026).
geo.sqlite            → /var/data/geo.sqlite          (geo_garbage, путь GEO_SQLITE_PATH)
app/*                 → /opt/fgs/app/                  (districts.json, cis_extended_cities..json, geo/, utils/geo_uule.*)
geonamescache_pkg/    → пакет geonamescache в /opt/fgs/venv (версия в versions.txt)
Быстрый откат фильтров на старые данные без копирования: GEOBASE_OFF=1 в /opt/fgs/server.env и перезапуск.
Целостность: sha256sum -c SHA256SUMS
TXT
cd "$D" && find . -type f ! -name SHA256SUMS -exec sha256sum {} \; > SHA256SUMS
chown -R fgs:fgs "$D"
cat "$D/versions.txt"; du -sh "$D"; ls -la "$D" "$D/app"; df -h /var/data | tail -1
