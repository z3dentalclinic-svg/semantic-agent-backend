"""frag_probe_en.py — откуда берутся ключи с обломком слова сида («can you take i ibuprofen …», «c you take ibuprofen …»).

Читает сохранённый итог пре-фильтра (chain-cache) и журнал наших запросов. Печатает только числа и сломанные варианты
самого сида, которые набирали мы (без хвостов); ключи не печатаются.
Запуск: python -m parser.frag_probe_en --out-base /opt/fgs/prefilter_en/out --seed "can you take ibuprofen"
"""
import argparse
import collections
import glob
import gzip
import os
import pickle
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def slug_of(seed):
    return ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--seed', required=True)
    a = ap.parse_args()
    files = sorted(glob.glob(os.path.join(a.out_base, 'chain-cache', f'pre-{slug_of(a.seed)}-*.pkl.gz')), key=os.path.getmtime)
    d = pickle.load(gzip.open(files[-1], 'rb'))
    order, qlog = d['qlog']
    sw = a.seed.lower().split()
    n = len(sw)
    groups = collections.defaultdict(list)
    for k in d['ev']:
        T = k.split()
        for i, t in enumerate(T):
            if len(t) != 1 or not t.isalpha() or t in sw:
                continue
            nxt = T[i + 1] if i + 1 < len(T) else ''
            if nxt in sw and nxt.startswith(t):
                groups[f'двоение «{t} {nxt}»'].append((k, i))
            for j, w in enumerate(sw):
                if len(w) > 1 and w.startswith(t) and w not in T and ((j + 1 < n and nxt == sw[j + 1]) or (j and i and T[i - 1] == sw[j - 1])):
                    groups[f'«{t}» вместо «{w}»'].append((k, i))
    for g, ks in sorted(groups.items(), key=lambda x: -len(x[1]))[:12]:
        letter = g.split('«')[1][0]
        share_all, clean, typed = [], 0, collections.Counter()
        for k, _i in ks:
            qs = [order[x] for x in qlog.get(k, ())]
            has = [q for q in qs if letter in q.lower().split()]
            share_all.append(len(has) / max(1, len(qs)))
            clean += any(all(w in q.lower().split() for w in sw) and letter not in q.lower().split() for q in qs)
            for q in has:
                T = q.lower().split()
                m = min((i for i, x in enumerate(T) if x == letter), default=0)
                typed[' '.join(T[max(0, m - 3):m + 2])[:40]] += 1
        share_all.sort()
        print(f"{g}: ключей {len(ks)}; доля наших запросов с отдельной буквой — медиана {share_all[len(share_all) // 2]:.2f}, мин {share_all[0]:.2f}; "
              f"ключей, пришедших и на чистый сид, {clean}; что набирали: {typed.most_common(6)}")


if __name__ == '__main__':
    main()
