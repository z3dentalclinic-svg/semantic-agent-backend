#!/usr/bin/env bash
# Только чтение: сверка прогонов двух соседних сидов исследования (02.01: у solar panel installation и laser eye surgery одинаковое число
# сырых ключей префикса — проверить, что прогоны разные и каждый шёл по своему сиду). На экран — только числа и номера прогонов.
# Запуск: Actions → «Server task» → ветка en-research-new → ops/research_new_en_runs.sh
set -uo pipefail
OUT=/opt/fgs/prefilter_en/out/research-new
[ -f "$OUT/state.json" ] || { echo "состояния ещё нет"; exit 0; }
nice -n 15 /opt/fgs/venv/bin/python - "$OUT/state.json" <<'PY'
import collections, gzip, json, os, re, sys
d = json.load(open(sys.argv[1], encoding='utf-8'))
A, B = 'solar panel installation', 'laser eye surgery'
KW = re.compile(r'"keyword"\s*:\s*("(?:[^"\\]|\\.)*")')
norm = lambda s: ' '.join(str(s).lower().split())
keys = {}
for p in ('suffix', 'prefix', 'infix', 'missed'):
    for seed in (A, B):
        x = ((d.get('runs') or {}).get(seed) or {}).get(p)
        if not (x and x.get('ok')):
            print(f"{p} / {seed}: прогона ещё нет")
            continue
        rd = os.path.join(f'/var/data/{p}_en_runs', str(x.get('run_id')))
        try:
            m = json.load(open(os.path.join(rd, 'meta.json'), encoding='utf-8'))
        except Exception as e:
            m = {'error': type(e).__name__}
        ks = set()
        with gzip.open(os.path.join(rd, 'keywords.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for line in f:
                mm = KW.search(line)
                if mm:
                    ks.add(norm(json.loads(mm.group(1))))
        keys[(p, seed)] = ks
        st, words, rows, res = collections.Counter(), collections.Counter(), 0, 0
        with gzip.open(os.path.join(rd, 'trace.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for line in f:
                try:
                    t = json.loads(line)
                except ValueError:
                    st['битая строка'] += 1
                    continue
                rows += 1
                st[str(t.get('status'))] += 1
                q = norm(t.get('query_sent'))
                for w in ('solar', 'laser', 'panel', 'surgery'):
                    if w in q:
                        words[w] += 1
                res += len(t.get('results') or ())
        print(f"{p} / {seed}: прогон {x.get('run_id')}; очередь {x.get('batch_id')}; в описании прогона сид «{m.get('seed')}», статус {m.get('status')}, запросов {m.get('total_queries')}, "
              f"ключей {m.get('total_keywords')}, начат {m.get('started_at')}, закончен {m.get('finished_at')}; файл ключей: разных {len(ks)}, со словом solar {sum('solar' in k for k in ks)}, "
              f"со словом laser {sum('laser' in k for k in ks)}; трасса: строк {rows}, статусы {dict(st)}, подсказок в ответах {res}, запросов со словами {dict(words)}; попытки {x.get('attempts')}")
    if (p, A) in keys and (p, B) in keys:
        a, b = keys[(p, A)], keys[(p, B)]
        print(f"   {p}: ключей у первого сида {len(a)}, у второго {len(b)}, общих {len(a & b)}")
PY
exit 0
