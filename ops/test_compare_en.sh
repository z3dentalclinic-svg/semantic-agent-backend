#!/usr/bin/env bash
# Только чтение: сверка тестового английского парсера с исследованием на новых сидах (parser/test_compare_en.py). На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-research-new → ops/test_compare_en.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_research"
SVC_PY=/opt/fgs/venv/bin/python
# код обновляется и при идущем исследовании: в ветку только добавляются файлы, файлы цепочки и самого исследования не меняются
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-research-new && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=15 -p MemoryMax=1500M -p RuntimeMaxSec=600 "$SVC_PY" -m parser.test_compare_en --out-base "$BASE/out" --tag n0 2>&1 | cut -c1-1400   # 01.01: метка n0 (цепочка без «контроля»); было без --tag (n1) и cut -c1-900
exit 0
