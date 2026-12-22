"""
l15_subst_probe_en.py — бесплатный замер: чем Google заменяет уточнение сида и где стоит слово — рядом с уточнением
или вместо него. Моделей и запросов к Google нет: считаются только готовые прогоны парсеров.

Задача Andrew от 22.12.2026: совместить две идеи.
  1. (другой чат) Спросить не модель, а сам Google: в данных парсинга записано, на какой наш запрос он вернул каждый
     ключ. Если на запрос с целым сидом он часто возвращает ключ, где вместо уточнения стоит другое условие
     («no credit card» вместо «no deposit»), — Google сам считает эти условия взаимозаменяемыми.
  2. (этот чат) Слово, которое часто стоит РЯДОМ с уточнением (7 seater, airport, город), — добавка, а не замена;
     слово, которое стоит ВМЕСТО уточнения и рядом с ним почти не встречается (credit card, men's), — замена.

Что считает (по каждому сиду и каждому уточнению):
  • ключи с целым сидом и ключи без уточнения (остальные слова сида на месте);
  • по фразам из списка, написанного вручную (ops/l15_en_subst_probe.json), — строки #P с текстом фразы;
  • по всем фразам, найденным в ключах, — строки #X и #W с отпечатками вместо текста (ключи не печатаются).
Числа у фразы: в скольких ключах без уточнения она есть (kn), в скольких ключах с целым сидом (kw), сколько разных
наших запросов с ЦЕЛЫМ сидом вернули ключ с ней без уточнения (qi), из них без подсказки первой буквой (qu), сколько
запросов со СЛОМАННЫМ сидом (qb).

Запуск:  python -m parser.l15_subst_probe_en --conf ops/l15_en_subst_probe.json
"""
import argparse
import collections
import hashlib
import importlib.util
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_extra = os.environ.get('EN_EXTRA_SITE')                   # библиотеки отдельной папки (wordfreq) — как в parser/l2_run_en.py
if _extra and os.path.isdir(_extra) and _extra not in sys.path:
    sys.path.append(_extra)
L15_SUBST_PROBE_EN_BUILD = "l15_subst_probe_en_0.1"
RX = re.compile(r"[a-z0-9]+")
ARTICLES = frozenset("a an the".split())
NEG = frozenset("no not without non never none".split())
# служебные слова: в ядро сида не входят и сами фразой-заменой не считаются (только для этого замера)
FUNC = frozenset(("a an the of in on at to for from by with and or is are was be do does did can could will would should "
                  "i you he she it we they me my your our their this that these those there here what which who whom whose "
                  "how much many when where why near s t d ll re ve m vs v as if than then so up out off over under about into "
                  "per via").split())
ADD_RATIO = 1.0              # доля среди ключей с целым сидом / доля среди ключей без уточнения: не ниже — «добавка»
ADD_MIN = 3                  # и не меньше стольких ключей с целым сидом


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def stem(word: str) -> str:
    """Та же грубая основа, что в L1.5 (_cond_stem) и L2.5 (_stem)."""
    w = word
    if len(w) > 4:
        if w.endswith("ies") and len(w) > 5:
            w = w[:-3] + "y"
        else:
            for suf in ("ings", "ing", "ers", "est", "ed", "es", "er", "s"):
                if w.endswith(suf) and len(w) - len(suf) >= 3:
                    w = w[:-len(suf)]
                    break
    if len(w) > 3 and w.endswith("e"):
        w = w[:-1]
    return w


def toks(text: str):
    return RX.findall(text.lower())


def norm(tokens):
    """Слова для сравнения фраз: без артиклей, отрицания сведены к «no», остальное — основы."""
    return ["no" if t in NEG else stem(t) for t in tokens if t not in ARTICLES]


def remainder(key_tokens, drop_stems):
    """Слова ключа без слов сида: каждое слово сида снимается один раз (второе «no» остаётся в ключе)."""
    left = collections.Counter(drop_stems)
    out = []
    for t in key_tokens:
        s = stem(t)
        if left.get(s, 0) > 0:
            left[s] -= 1
            out.append(None)                               # место слова сида: фразы через него не склеиваются
        else:
            out.append(t)
    return out


def has_all(key_tokens, need_stems) -> bool:
    have = collections.Counter(stem(t) for t in key_tokens)
    need = collections.Counter(need_stems)
    return all(have.get(s, 0) >= n for s, n in need.items())


def ngrams(rem, nmax=4):
    """Все фразы остатка в 1–nmax слов подряд (после norm): [(фраза, слова как в ключе)]. Через слово сида не склеиваются."""
    out = []
    seg = []
    for t in list(rem) + [None]:
        if t is None:
            if seg:
                kept = [x for x in seg if x not in ARTICLES]
                nn = norm(kept)
                for i in range(len(nn)):
                    for n in range(1, nmax + 1):
                        if i + n <= len(nn):
                            out.append((" ".join(nn[i:i + n]), kept[i:i + n]))
            seg = []
        else:
            seg.append(t)
    return out


def h12(*parts) -> str:
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:12]


def analyse(seed, qualifier, keys_queries, phrases, optional=()):
    """keys_queries: {ключ: [запрос, …]}. → сводка, строки фраз из списка, строки найденных фраз, строки слов."""
    st = toks(seed)
    qt = toks(qualifier)
    assert all(t in st for t in qt), (seed, qualifier)
    seed_stems = [stem(t) for t in st]
    q_left = collections.Counter(qt)
    core = []
    for t in st:                                           # ядро — слова сида без уточнения и без служебных
        if q_left.get(t, 0) > 0:
            q_left[t] -= 1
        elif t not in FUNC and t not in optional:          # optional — слова сида, без которых ключ тоже берём в счёт (best)
            core.append(stem(t))
    qneed = [stem(t) for t in qt if len(t) >= 4] or [stem(t) for t in qt]

    def q_missing(ktoks) -> bool:
        have = {stem(t) for t in ktoks}
        return not all(s in have for s in qneed)

    seed_cnt = collections.Counter(st)

    def intact(q: str):
        """(запрос с целым сидом?, добавленные нами слова запроса)."""
        left = collections.Counter(seed_cnt)
        extra = []
        for t in toks(q):
            if left.get(t, 0) > 0:
                left[t] -= 1
            else:
                extra.append(t)
        return (sum(left.values()) == 0), extra

    qinfo = {}
    WITH, WITHOUT = {}, {}
    for k, qs in keys_queries.items():
        kt = toks(k)
        if not has_all(kt, core):
            continue
        for q in qs:
            if q not in qinfo:
                qinfo[q] = intact(q)
        if q_missing(kt):
            WITHOUT[k] = (remainder(kt, core), qs)
        elif has_all(kt, seed_stems):
            WITH[k] = (remainder(kt, seed_stems), qs)
    n_with, n_without = len(WITH), len(WITHOUT)

    # слова: рядом с уточнением (kw) или вместо него (kn)
    wkw, wkn = collections.Counter(), collections.Counter()
    for rem, _ in WITH.values():
        for w in {stem(t) for t in rem if t}:
            wkw[w] += 1
    for rem, _ in WITHOUT.values():
        for w in {stem(t) for t in rem if t}:
            wkn[w] += 1

    def is_add(w: str) -> bool:
        if w in FUNC or w in ARTICLES or w.isdigit() or len(w) == 1:
            return True
        pw = wkw[w] / n_with if n_with else 0.0
        pn = wkn[w] / n_without if n_without else 0.0
        return wkw[w] >= ADD_MIN and pw >= ADD_RATIO * pn

    def hinted(extra, words) -> bool:
        return any(w.startswith(e) for e in extra for w in words)

    # фразы: по ключам без уточнения — запросы; по ключам с целым сидом — только счёт ключей
    xkn, xkw = collections.Counter(), collections.Counter()
    xqi, xqu, xqb = collections.defaultdict(set), collections.defaultdict(set), collections.defaultdict(set)
    drop_q = set()                                         # запросы с целым сидом, вернувшие ключ без уточнения и без замены
    any_q = set()                                          # запросы с целым сидом, вернувшие любой ключ без уточнения
    for k, (rem, qs) in WITHOUT.items():
        grams = {}
        for ph, words in ngrams(rem):
            grams.setdefault(ph, words)
        for ph, words in grams.items():
            xkn[ph] += 1
            for q in qs:
                ok, extra = qinfo[q]
                if ok:
                    xqi[ph].add(q)
                    if not hinted(extra, words):
                        xqu[ph].add(q)
                else:
                    xqb[ph].add(q)
        plain = all((t is None) or is_add(stem(t)) or t in NEG for t in rem)
        for q in qs:
            if qinfo[q][0]:
                any_q.add(q)
                if plain:
                    drop_q.add(q)
    for k, (rem, _) in WITH.items():
        for ph in {ph for ph, _w in ngrams(rem)}:
            xkw[ph] += 1

    summ = {"seed": seed, "qualifier": qualifier, "core": core, "keys_with": n_with, "keys_without": n_without,
            "queries_all": len(qinfo), "queries_intact": sum(1 for v in qinfo.values() if v[0]),
            "intact_returned_without": len(any_q), "intact_plain_drop": len(drop_q)}
    rows_p = []
    for ph in phrases:
        key = " ".join(norm(toks(ph)))
        rows_p.append((ph, xkn[key], xkw[key], len(xqi[key]), len(xqu[key]), len(xqb[key])))
    rows_x = []
    for ph in sorted(xkn, key=lambda p: (-len(xqu[p]), -xkn[p])):
        ws = ph.split()
        if all(is_add(w) or w == "no" for w in ws):        # фраза только из добавок — не замена
            continue
        if ws[0] != "no" and is_add(ws[0]) or is_add(ws[-1]):   # фраза должна начинаться и кончаться не добавкой
            continue
        rows_x.append((ph, xkn[ph], xkw[ph], len(xqi[ph]), len(xqu[ph]), len(xqb[ph])))
    rows_w = [(w, wkw[w], wkn[w]) for w in sorted(set(wkw) | set(wkn), key=lambda w: -(wkw[w] + wkn[w]))
              if wkw[w] + wkn[w] >= 3 and w not in FUNC]
    return summ, rows_p, rows_x, rows_w


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--conf", default="ops/l15_en_subst_probe.json")
    ap.add_argument("--top", type=int, default=140)
    a = ap.parse_args(argv)
    from parser.prefilter_input_en import load_records
    from parser.prefilter_run_en import RUNS_ENV, run_file
    conf = json.load(open(a.conf if os.path.isabs(a.conf) else os.path.join(ROOT, a.conf), encoding="utf-8"))
    print(f"замер замен уточнения {L15_SUBST_PROBE_EN_BUILD}: сидов {len(conf['seeds'])}; граница добавки {ADD_RATIO}, не меньше {ADD_MIN} ключей")
    for seed, c in conf["seeds"].items():
        runs = []
        for r in c["runs"]:
            parser, _, value = r.partition("=")
            assert parser in RUNS_ENV, r
            runs.append((value, parser, run_file(parser, value)))
        R, info = load_records(seed, runs)
        kq = {k: sorted({q for q, _cp in x["queries"]}) for k, x in R.items()}
        slug = "".join(ch if ch.isalnum() else "-" for ch in seed.lower())[:40]
        print(f"== {slug}: ключей в прогонах {len(kq)}, записей об источниках {info['sources']}, без запроса {info['sources_without_query']}", flush=True)
        for qual, phrases in c["qualifiers"].items():
            summ, rows_p, rows_x, rows_w = analyse(seed, qual, kq, phrases, optional=tuple(c.get("optional") or ()))
            qs = qual.replace(" ", "_")
            print(f"#S {slug} {qs} " + json.dumps(summ, ensure_ascii=False), flush=True)
            for ph, kn, kw, qi, qu, qb in rows_p:
                print(f"#P {slug} {qs} {ph.replace(' ', '_')} kn={kn} kw={kw} qi={qi} qu={qu} qb={qb}")
            for ph, kn, kw, qi, qu, qb in rows_x[:a.top]:
                print(f"#X {slug} {qs} {h12('l15x', seed, qual, ph)} {kn} {kw} {qi} {qu} {qb}")
            for w, kw, kn in rows_w[:300]:
                print(f"#W {slug} {qs} {h12('l15w', seed, qual, w)} {kw} {kn}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
