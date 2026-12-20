#!/usr/bin/env bash
# Какие названия сработали в правиле «названо другое место» (сид «solicitors london», последний прогон цепочки).
# Печатает отпечатки названий (с солью) и сколько ключей срезано по каждому; сами названия и ключи не печатаются.
# Только чтение готового итога; сервис не трогает.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
RES="$BASE/out/l2-solicitors-london-mixed/result.jsonl.gz"
[ -f "$RES" ] || { echo "нет итога прогона"; exit 1; }
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" - "$RES" <<'PY'
import collections, gzip, hashlib, json, re, sys
rows = [json.loads(l) for l in gzip.open(sys.argv[1], 'rt', encoding='utf-8')]
salt = hashlib.sha256(("l15|" + "\n".join(sorted(r['keyword'] for r in rows))).encode('utf-8')).hexdigest()
c = collections.Counter()
for r in rows:
    if r.get('code') == 'q':
        m = re.search(r"«(.+)»", r.get('reason') or '')
        if m:
            c[m.group(1)] += 1
print(f"#M ключей={len(rows)} срезано={sum(c.values())} названий={len(c)} соль16={salt[:16]}")
for name, n in c.most_common():
    print(f"N {hashlib.sha256(f'{salt}|{name}'.encode('utf-8')).hexdigest()[:12]} {n}")
PY
