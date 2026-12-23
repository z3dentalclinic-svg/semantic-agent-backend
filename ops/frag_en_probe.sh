#!/usr/bin/env bash
# Проба правила «обломок слова сида» по всем сидам. Только чтение сохранённого итога пре-фильтра; ключи не печатаются.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
cd "$BASE/src" || exit 1
sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 nice -n 19 timeout 380 /opt/fgs/venv/bin/python -m parser.frag_probe_en --out-base "$BASE/out"
exit 0
