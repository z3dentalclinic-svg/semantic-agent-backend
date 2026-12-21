#!/usr/bin/env bash
# Какие модели доступны ключам сервиса у каждого поставщика (parser/l3_models_en.py) — для сверки L3 EN.
# Бесплатно: запрашиваются только списки моделей. Ничего не меняет, сервис не трогает.
# Ключи процесс получает из настроек сервиса; на экран выводятся только названия моделей.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l3_en_models.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
[ -d "$BASE/src" ] || { echo "нет установки"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=300 \
  "$SVC_PY" -m parser.l3_models_en 2>&1 | grep -vE '^\s*$' || echo "завершилось с ошибкой"
