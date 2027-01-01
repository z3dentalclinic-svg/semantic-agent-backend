#!/usr/bin/env bash
# Только чтение: сверка внешней выгрузки ключей (отпечатки в ops/ext_compare_en/*.json) с сырьём исследования, итогом фильтров и
# находками тестового парсера (parser/ext_compare_en.py). Сервис, парсеры и фильтры не трогаются, запросов к Google и моделям нет.
# На экран — только числа. Запуск: Actions → «Server task» → ветка en-research-new → ops/ext_compare_en.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_ext"
SVC_PY=/opt/fgs/venv/bin/python
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch en-research-new https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-research-new && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" \
  -p Nice=15 -p MemoryMax=1500M -p RuntimeMaxSec=600 "$SVC_PY" -m parser.ext_compare_en --out-base "$BASE/out" 2>&1 | cut -c1-1500
exit 0
