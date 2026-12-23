"""
groups_run_en.py — сверка групп (filters/group_check_en.py) по готовому итогу цепочки.

Читает из закрытой папки итог сида (result.jsonl.gz, meta.json), собирает группы ключей, прошедших через модели, и спрашивает
про них сильную модель. Таблица групп пишется в groups.json рядом с итогом; сам итог не меняется.

Задание — ops/groups_en_job.json: {"tag": "w3", "seeds": ["…"], "budget_usd": 1.0, "model": "…", "effort": "low"}
На экран — числа и отпечатки слов: #Q <сид> <отпечаток> <оставлено> <убрано> <первый ответ><второй ответ>.
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from parser import chain_run_en as C                                                    # noqa: E402 — он же подключает папку с wordfreq
from wordfreq import zipf_frequency as zf                                              # noqa: E402

_g = C.R0._load('group_check_en', os.path.join('filters', 'group_check_en.py'))


def verdicts(rows) -> dict:
    """{ключ: 1 оставлен / 0 убран} — только ключи, которые видела хотя бы одна модель."""
    return {r['keyword']: int(r['label'] == 'VALID') for r in rows if r.get('l25_score') is not None or r.get('l3') is not None}


def seed_forms_of(seed: str, keys) -> set:
    """Слова сида и их формы, какие встретились в ключах (одна основа). Слова на -er (heater, runners, fitter) — не форма
    слова сида, а отдельное слово: оно само составляет группу."""
    own = set(C._tails._tok(seed))
    st = {C._l25._stem(t) for t in own}
    er = lambda t: re.search(r'(er|ers|or|ors)$', t) is not None
    return {t for k in keys for t in C._tails._tok(k) if C._l25._stem(t) in st and not er(t)} | own


def place_test(seed: str, geo):
    names = getattr(geo, 'names', None) or {}
    return lambda t: t in names and (' ' in t or zf(t, 'en') < 4.0)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--job', default=os.path.join(ROOT, 'ops', 'groups_en_job.json'))
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(a.job, encoding='utf-8'))
    budget = C.Budget(float(job.get('budget_usd') or 0))
    model, effort = job.get('model') or _g.MODEL, job.get('effort') or _g.EFFORT
    prices = C._l3.PRICES[model]
    try:
        for seed in job['seeds']:
            slug = C.slug_of(seed)
            d = os.path.join(a.out_base, f"{job['tag']}-{slug}")
            meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
            rows = [json.loads(x) for x in gzip.open(os.path.join(d, 'result.jsonl.gz'), 'rt', encoding='utf-8')]
            V = verdicts(rows)
            geo, _i = C.R0.make_geo(job.get('geo') or 'mixed', list(V))
            isp = place_test(seed, geo)
            sf = seed_forms_of(seed, V)
            G = _g.groups_of(V, sf, C.R0._l0.FUNCTION_WORDS, isp, C.R0._l0.NEGATIONS)
            est = len(G) * 0.0012 * prices[1] / 40                # замер 23.12.2026: 412 групп — 42 цента, 98 — 10 центов
            print(f"== {slug}: ключей от моделей {len(V)}, групп {len(G)}, оценка ${est:.3f}", flush=True)
            budget.check(est, slug)
            r = _g.check_groups(V, seed, meta['card_lines'], sf, C.R0._l0.FUNCTION_WORDS, C._l25._call_openai, prices, isp, C.R0._l0.NEGATIONS,
                                model, effort)
            budget.add(r['cost_usd'], 'openai')
            with open(os.path.join(d, 'groups.json'), 'w', encoding='utf-8') as f:
                json.dump(dict(r, seed=seed, model=f'{model}:{effort}'), f, ensure_ascii=False, indent=1)
            n = collections.Counter(g['answer'] for g in r['groups'])
            print(f"сверка групп ({r['build']}, {model}:{effort}): ответы {dict(n)}, запросов {r.get('requests')}, ${r['cost_usd']:.4f}, {r['sec']} с; "
                  f"в мусор {len(r['cut'])} ключей, вернуть {len(r['back'])}; {r['errors'] or ''}", flush=True)
            for g in r['groups']:
                h = hashlib.sha256(f"tail|{seed}|{g['term']}".encode('utf-8')).hexdigest()[:12]
                print(f"#Q {slug} {h} {g['n_keep']} {g['n_cut']} {g['first'] or '-'}{g['second'] or '.'}")
    finally:
        print(f"РАСХОД: ${budget.spent:.4f} " + ' '.join(f"{k} ${v:.4f}" for k, v in budget.by.items()))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
