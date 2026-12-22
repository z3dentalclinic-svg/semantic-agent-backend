#!/usr/bin/env bash
# Проба запроса справки о сиде (parser/l25_cards_probe_en.py): что пишет автор справки по пробной пятой строке
# «Равнозначные: …». ПЛАТНЫЕ вызовы автора справки (GPT-6.3 Astra, около 1 цента за справку), потолок $0.30.
# Судья не вызывается, ключи парсинга не читаются, сервис не трогается. Ключ OpenAI — из настроек сервиса, на экран не выводится.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l25_en_cards_probe.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# первый запуск 22.12.2026: сиды с уточнениями по 3 (цена и стоимость — по 2), сиды без уточнений и четыре сида из других ниш — по одной
# SEEDS="car hire no deposit=3|mobile tyre fitting near me=3|best women's running shoes=3|rtx 3060 price=2|how much does it cost to replace a boiler=2|iphone repair=1|solicitors london=1|24 hour plumber near me=1|second hand bikes dublin=1|same day flower delivery=1|vegan protein powder=1"
# VARIANT="equiv"
# второй запуск 22.12.2026: вторая пробная редакция — отдельная строка «Близкие» (условия, которые на практике значат то же)
SEEDS="car hire no deposit=2|mobile tyre fitting near me=2|best women's running shoes=1|24 hour plumber near me=1|second hand bikes dublin=1"
VARIANT="equiv2"
[ -d "$BASE/src" ] || { echo "нет установки"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=240 \
  "$SVC_PY" -m parser.l25_cards_probe_en --seeds "$SEEDS" --variant "$VARIANT" --budget 0.30 2>&1 | grep -vE '^\s*$' || echo "проба завершилась с ошибкой"
echo "сервис: $(systemctl is-active fgs-backend || true)"
