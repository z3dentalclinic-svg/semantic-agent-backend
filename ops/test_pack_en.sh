#!/usr/bin/env bash
# Закрытая выгрузка готовых прогонов тестового парсера (parser/test_pack_en.py). Запросов к Google и платных нет; парсеры, карта и сервис не меняются. На экран — только числа.
# С какого момента и под каким именем — ops/test_pack_en_job.txt («20270102-130000 test-k1»). Запуск: Actions → «Server task» → ветка en-map-rebuild → ops/test_pack_en.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_map_crawl"
[ -d "$SRC/.git" ] || { echo "нет папки кода $SRC"; exit 1; }
for U in fgs-map-check fgs-map-crawl; do systemctl is-active --quiet $U && { echo "из этой папки кода идёт $U — не обновляю"; exit 0; }; done
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-map-rebuild && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
read -r SINCE NAME < "$SRC/ops/test_pack_en_job.txt"
echo "тест: $(systemctl is-active fgs-test-parser 2>/dev/null || true); прогоны с $SINCE, имя $NAME"
cd "$SRC" && sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 EN_EXTRA_SITE="$SITE" nice -n 10 /opt/fgs/venv/bin/python -m parser.test_pack_en --out-base "$BASE/out" --since "$SINCE" --name "$NAME"
exit 0
