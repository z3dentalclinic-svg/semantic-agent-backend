#!/usr/bin/env bash
# Что общая гео-база знает о названиях из ключей сида «solicitors london» (для правила «другое место»).
# Печатает только отпечатки названий, население, страну и расстояние до Лондона. Базу только читает; сервис не трогает.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l2_en_geoprobe.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
cd "$BASE/src"
GBP=$(tr '\0' '\n' < "/proc/$(systemctl show -p MainPID --value fgs-backend)/environ" 2>/dev/null | grep -E '^GEOBASE_PATH=' || true)
RES="$BASE/out/l2-solicitors-london-mixed/result.jsonl.gz"
[ -f "$RES" ] || { echo "нет итога прогона $RES"; exit 1; }
sudo -u fgs -H env ${GBP:-GEOBASE_PATH=/var/data/geobase.sqlite} nice -n 19 "$BASE/venv/bin/python" -m parser.geo_probe_en --result "$RES" --place london
