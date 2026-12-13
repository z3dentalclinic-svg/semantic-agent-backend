#!/usr/bin/env bash
# Р3: канонические имена Google Ads (таблица геотаргетов) для 10 стран RU-версии без uule.
# Только чтение: файл качается во /tmp сервера, в журнал печатаются города со статусом Active.
# Запуск: Actions → Server task → ops/geotargets_r3.sh
set -uo pipefail
URL="https://developers.google.com/static/google-ads/api/data/geo/geotargets-2026-10-06.csv.zip"
cd /tmp && rm -f gt_r3.zip
curl -sSL -o gt_r3.zip "$URL" && echo "zip: $(stat -c%s gt_r3.zip) bytes"
/opt/fgs/venv/bin/python - <<'PY'
import zipfile, csv, io, json
z = zipfile.ZipFile('/tmp/gt_r3.zip'); name = z.namelist()[0]
rows = csv.reader(io.TextIOWrapper(z.open(name), encoding='utf-8'))
hdr = next(rows); print('HDR', json.dumps(hdr))
want = {'UZ', 'KG', 'TJ', 'TM', 'AZ', 'AM', 'GE', 'LT', 'LV', 'EE'}
n = 0
for r in rows:
    d = dict(zip(hdr, r))
    if d.get('Country Code') in want and d.get('Target Type') == 'City':
        print('GT\t' + json.dumps([d.get('Country Code'), d.get('Name'), d.get('Canonical Name'), d.get('Status')], ensure_ascii=False))
        n += 1
print('TOTAL', n)
PY
rm -f /tmp/gt_r3.zip
