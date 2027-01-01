"""
Ext Links EN v0.1 — какие связки карты не дорабатывают (Andrew 01.01.2027, 04:57: «карта огромная, значит не по всем префиксам он отдаёт
по 10 подсказок; нужно понять, какие именно связки не дорабатывают — буква, биграммы, знаки или ещё что-то»).
Берёт ключи, которых у нас нет, но Google их знает (проверка parser/ext_missing_en.py --mode exists), и трассы четырёх прогонов
исследования по сиду. Для каждого запроса трассы смотрит, на какие из этих ключей он «нацелен»: всё, что набрано слева от курсора, —
начало ключа, всё, что справа, — стоит в ключе дальше. Ключ в ответ не пришёл (иначе он был бы в сырье), поэтому по каждому ключу видно:
  • до какой глубины карта по нему дошла (сколько букв ключа, кроме слов сида, было набрано в самом точном запросе);
  • был ли ответ на этот запрос полным (10 подсказок и больше — ключ не влез в лимит) или неполным (место было, а ключа Google не дал).
Для сравнения — те же числа по общим ключам: каким запросом (глубина, вид значения, блок) они были получены.
Только читает трассы и готовые итоги; сети нет. Парсеры, карта, фильтры и сервис не меняются. На экран — только числа.
"""
import argparse
import bisect
import collections
import gzip
import json
import os

from parser.ext_missing_en import ROOT, groups, pct, shape
from parser.merge_en import canon
from parser.test_compare_en import PARSERS, slug_of

EXT_LINKS_EN_BUILD = 'ext_links_en_0.1'
FULL = 10


def kind(v):
    """Вид значения перебора."""
    v = ''.join(str(v or '').lower().split())
    if not v:
        return 'ничего не набрано'
    if v.isalpha():
        return {1: 'буква', 2: 'две буквы', 3: 'три буквы'}.get(len(v), 'слово')
    if v.isdigit():
        return 'цифры'
    if any(ch.isalnum() for ch in v):
        return 'буквы со знаками или цифрами'
    return 'знак'


def dname(d):
    return {0: 'ничего, кроме сида', 1: '1 буква', 2: '2 буквы', 3: '3 буквы'}.get(d, '4 буквы и больше')


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'ext_missing_en_job.json'), encoding='utf-8'))
    st = json.load(open(os.path.join(a.out_base, 'research-new', 'state.json'), encoding='utf-8'))
    for seed in job['seeds']:
        slug = slug_of(seed)
        only_ext, both, _only_us, _gv, _orig = groups(a, job, seed)
        with gzip.open(os.path.join(a.out_base, 'research-new', f'exists-{slug}.json.gz'), 'rt', encoding='utf-8') as g:
            hit = json.load(g)['hit']
        known = {h for h in only_ext if hit.get(h) == 'сам ключ'}
        unknown = {h for h in only_ext if hit.get(h) == 'нет'}
        keys = sorted(known | unknown)
        seedw = collections.Counter(canon(seed).split())
        stems = [w[:6] for w in seed.split()]
        print(f"{EXT_LINKS_EN_BUILD}: сид «{seed}»; ключей только в выгрузке: Google знает {len(known)}, не знает {len(unknown)}; общих ключей {len(both)}", flush=True)
        cache = {}
        sws = list(seedw)
        seed_tok = lambda w: len(w) >= 4 and any(x.startswith(w) or w.startswith(x[:6]) for x in sws)

        def aimed(L, lsp, R):
            key = (L, lsp, R)
            x = cache.get(key)
            if x is None:
                lo = bisect.bisect_left(keys, L)
                hi = bisect.bisect_left(keys, L + '\uffff') if L else len(keys)
                x = []
                for i in range(lo, hi):
                    rest = keys[i][len(L):]
                    if lsp and L and rest and not rest.startswith(' '):
                        continue
                    toks, j, ok = rest.split(), 0, True
                    for t in R:
                        try:
                            j = toks.index(t, j) + 1
                        except ValueError:
                            ok = False
                            break
                    if ok:
                        x.append(i)
                cache[key] = x
            return x

        # по ключу: глубина → [запросов, из них с полным ответом]; виды значения и блоки на самой большой глубине
        per = [dict() for _ in keys]
        perk = [dict() for _ in keys]
        found = {}                                            # общий ключ → (глубина, вид, парсер|блок) самого мелкого запроса, который его вернул
        memo, hist, nrows, blk = {}, collections.Counter(), collections.Counter(), {}
        for p in PARSERS:
            r = (st['runs'].get(seed) or {}).get(p) or {}
            d = os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs'
            f = os.path.join(d, str(r.get('run_id')), 'trace.jsonl.gz')
            if not (r.get('ok') and os.path.isfile(f)):
                print(f'{p}: трассы нет')
                continue
            with gzip.open(f, 'rt', encoding='utf-8') as g:
                for line in g:
                    try:
                        t = json.loads(line)
                    except ValueError:
                        continue
                    nrows[p] += 1
                    if t.get('status') not in ('ok', 'empty'):
                        continue
                    q = str(t.get('query_sent') or '')
                    cp = t.get('cp_override')
                    cp = len(q) if cp is None else max(0, min(int(cp), len(q)))
                    left, right = q[:cp], q[cp:]
                    L, R = canon(left), tuple(canon(right).split())
                    lsp = left != left.rstrip() or (not L)
                    res = t.get('results') or ()
                    n = len(res)
                    hist[(p, '0' if n == 0 else '1–4' if n < 5 else '5–9' if n < FULL else '10 и больше')] += 1
                    # глубина — сколько букв набрано сверх слов сида; слово сида (целиком или обрезанное от 4 букв) в счёт не идёт
                    depth = min(sum(len(w) for w in L.split() if not seed_tok(w)) + sum(len(w) for w in R if not seed_tok(w)), 4)
                    kd, bl = kind(t.get('suffix_val')), f"{p}|{t.get('suffix_type')}"
                    for i in aimed(L, lsp, R):
                        x = per[i].setdefault(depth, [0, 0])
                        x[0] += 1
                        x[1] += 1 if n >= FULL else 0
                        y = perk[i].setdefault(depth, {})
                        z = y.setdefault((kd, bl), [0, 0])
                        z[0] += 1
                        z[1] += 1 if n >= FULL else 0
                    for kw in res:
                        c = memo.get(kw)
                        if c is None:
                            c = memo[kw] = canon(kw)
                        if c in both:
                            o = found.get(c)
                            if o is None or depth < o[0]:
                                found[c] = (depth, kd, bl)
        print(f"запросов в трассах: {dict(nrows)}; ответы по числу подсказок: " +
              '; '.join(f"{p}: " + ', '.join(f"{b} — {hist[(p, b)]}" for b in ('0', '1–4', '5–9', '10 и больше')) for p in PARSERS), flush=True)

        for name, S in (('GOOGLE ЗНАЕТ, У НАС НЕТ', known), ('Google не знает (для сравнения)', unknown)):
            idx = [i for i, k in enumerate(keys) if k in S]
            none = sum(1 for i in idx if not per[i])
            print(f"{name}: ключей {len(idx)}; ни один запрос карты на ключ не нацелен — {none} = {pct(none, len(idx))}")
            by = collections.defaultdict(lambda: [0, 0, 0])   # глубина → [ключей, все ответы полные, есть неполный ответ]
            kk = collections.defaultdict(lambda: [0, 0])      # (глубина, вид значения) → [ключей, из них упёрлись в лимит]
            bb = collections.defaultdict(lambda: [0, 0, 0])   # блок → [ключей, запросов, полных]
            for i in idx:
                if not per[i]:
                    continue
                d = max(per[i])
                n, full = per[i][d]
                x = by[d]
                x[0] += 1
                x[1 if full == n else 2] += 1
                kinds = collections.Counter()
                for (kd, bl), (c, fl) in perk[i][d].items():
                    kinds[kd] += c
                    y = bb[bl]
                    y[1] += c
                    y[2] += fl
                for bl in {b for (_k, b) in perk[i][d]}:
                    bb[bl][0] += 1
                top = kinds.most_common(1)[0][0]
                z = kk[(d, top)]
                z[0] += 1
                z[1] += 1 if full == n else 0
            for d in sorted(by):
                k, f1, f2 = by[d]
                print(f"  самый точный запрос набирал {dname(d)}: ключей {k} = {pct(k, len(idx))}; все ответы полные (ключ не влез в 10 подсказок) {f1} = {pct(f1, k)}; "
                      f"были неполные ответы без ключа {f2} = {pct(f2, k)}")
            for (d, kd), (k, f1) in sorted(kk.items(), key=lambda x: -x[1][0])[:12]:
                print(f"    {dname(d)}, вид значения «{kd}»: ключей {k}; упёрлись в лимит {f1} = {pct(f1, k)}")
            if S is known:
                for bl, (k, c, fl) in sorted(bb.items(), key=lambda x: -x[1][0])[:18]:
                    print(f"    блок {bl}: нацелен на {k} ключей самым точным запросом; запросов {c}, из них с полным ответом {fl} = {pct(fl, c)}")
                sh = collections.Counter()
                for i in idx:
                    if per[i]:
                        d = max(per[i])
                        n, full = per[i][d]
                        sh[(shape(keys[i], stems), dname(d), 'лимит' if full == n else 'неполный ответ')] += 1
                    else:
                        sh[(shape(keys[i], stems), 'нет запроса', '')] += 1
                for (s1, s2, s3), v in sh.most_common(14):
                    print(f"    {s1}; {s2}; {s3}: {v}")
        fd, fk, fb = collections.Counter(), collections.Counter(), collections.Counter()
        for c, (d, kd, bl) in found.items():
            fd[d] += 1
            fk[(d, kd)] += 1
            fb[bl] += 1
        print(f"ОБЩИЕ КЛЮЧИ (есть и у нас, и в выгрузке): {len(both)}, найден запрос в трассах для {len(found)}; самым мелким запросом, который вернул ключ, набрано: " +
              '; '.join(f"{dname(d)} — {v} = {pct(v, len(found))}" for d, v in sorted(fd.items())))
        for (d, kd), v in fk.most_common(10):
            print(f"    {dname(d)}, вид значения «{kd}»: {v}")
        print("    блоки: " + '; '.join(f"{b} {v}" for b, v in fb.most_common(16)))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
