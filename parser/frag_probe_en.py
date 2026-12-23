"""frag_probe_en.py — проба правила «обломок слова сида» (R18 пре-фильтра) по всем сидам: сколько ключей оно снимет.

Читает сохранённый итог пре-фильтра (chain-cache) и журнал наших запросов. Печатает только числа и отпечатки ключей.
Запуск: python -m parser.frag_probe_en --out-base /opt/fgs/prefilter_en/out
"""
import argparse
import glob
import gzip
import hashlib
import json
import os
import pickle
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def slug_of(seed):
    return ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args()
    seeds = json.load(open(os.path.join(ROOT, 'ops', 'chain_en_seeds.json'), encoding='utf-8'))['seeds']
    rx = re.compile(r"[a-z0-9'’]+")
    for seed in seeds:
        files = sorted(glob.glob(os.path.join(a.out_base, 'chain-cache', f'pre-{slug_of(seed)}-*.pkl.gz')), key=os.path.getmtime)
        if not files:
            print('нет', slug_of(seed))
            continue
        d = pickle.load(gzip.open(files[-1], 'rb'))
        order, qlog = d['qlog']
        sw = seed.lower().split()
        forms = {f for v in d['forms'].values() for f in v} | set(sw)
        n = len(sw)
        qt = {}
        out = []
        for k in d['ev']:
            T = k.split()
            for i, t in enumerate(T):
                if len(t) != 1 or not t.isalpha() or t in sw:
                    continue
                nxt = T[i + 1] if i + 1 < len(T) else ''
                kind = ''
                if len(nxt) >= 4 and nxt in forms and nxt.startswith(t):
                    kind = 'D'
                else:
                    for j, w in enumerate(sw):
                        if len(w) > 1 and w.startswith(t) and not any(f in T for f in (d['forms'].get(w) or [w])) and \
                                ((j + 1 < n and nxt == sw[j + 1]) or (j and i and T[i - 1] == sw[j - 1])):
                            kind = 'R'
                if not kind:
                    continue
                qs = qlog.get(k, ())
                has = clean = pair = 0
                for x in qs:
                    q = qt.get(x)
                    if q is None:
                        q = qt[x] = rx.findall(order[x].lower())
                    if t in q:
                        has += 1
                        if kind == 'D' and any(q[z] == t and z + 1 < len(q) and (t + q[z + 1]) in forms for z in range(len(q))):
                            pair += 1
                    elif all(w in q for w in sw):
                        clean += 1
                share = has / max(1, len(qs))
                out.append((kind, share, clean, pair, hashlib.sha256(f'frag|{seed}|{k}'.encode()).hexdigest()[:12]))
                break
        hit = [o for o in out if o[1] >= 0.98 and o[2] == 0]
        print(f"== {slug_of(seed)}: по виду подходят {len(out)}, буква наша и чистый сид не подтвердил {len(hit)} (двоение {sum(o[0] == 'D' for o in hit)}, из них со сломанной парой {sum(o[0] == 'D' and o[3] > 0 for o in hit)})")
        for o in hit:
            print(f"#H {slug_of(seed)} {o[0]} {o[3]} {o[4]}")
        for o in [o for o in out if o not in hit][:60]:
            print(f"#h {slug_of(seed)} {o[0]} {o[1]:.2f} {o[2]} {o[3]} {o[4]}")


if __name__ == '__main__':
    main()
