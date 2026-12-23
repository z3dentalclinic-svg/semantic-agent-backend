#!/usr/bin/env bash
# Откуда берутся ключи с обломком слова сида. Только чтение сохранённого итога пре-фильтра; ключи не печатаются.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin en-prefilter && sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
cd "$BASE/src" || exit 1
for S in "can you take ibuprofen" "iphone repair" "import car from uk"; do
  echo "== $S"
  sudo -u fgs -H env PYTHONDONTWRITEBYTECODE=1 nice -n 19 /opt/fgs/venv/bin/python -m parser.frag_probe_en --out-base "$BASE/out" --seed "$S"
done
exit 0
