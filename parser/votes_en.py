"""
votes_en.py — второе мнение: ключи готового итога цепочки (chain_run_en) проверяет ещё одна модель.

Ничего не меняет в итоге: берёт из закрытой папки сохранённый результат сида (result.jsonl.gz) и то, с чем ключи шли к
моделям (meta.json: справка, уточнения и их замены), спрашивает указанную модель той же инструкцией L3 и печатает буквы
ответов. Нужен, чтобы проверять ВСЕ ключи итога, а не выборку, и чтобы замерить, где модели расходятся.

Задание — ops/votes_en_job.json:
    {"tag": "w3", "seeds": ["…"], "classes": ["v25", "v3", "t3", "t0"], "specs": ["gpt-6.1-terra:medium"], "prompt": "rules2",
     "budget_usd": 1.0, "threads": 48, "disputed_with": "gpt-6.1-terra:medium"}
Классы ключей: v25 — валид без L3, v3 — валид от L3, t3 — мусор от L3, t0 — мусор бесплатных слоёв, g — спорные,
    c — спор: судья L2.5 сказал «нет», а L3 оставил.
disputed_with — спрашивать только ключи, где уже сохранённый ответ этой модели расходится с итогом цепочки (третий голос).
Ответы хранятся там же, где ответы L3 (paid/<сид>.jsonl), с тем же отпечатком условий: уже спрошенное не оплачивается.
Работа идёт порциями и сама останавливается по времени: следующий запуск продолжит с того же места.

На экран — числа и буквы: #O <сид> <модель> <строка> — по порядку сортировки всех ключей сида вместе с отложенными.
"""
import argparse
import collections
import gzip
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from parser import chain_run_en as C                                                    # noqa: E402

VOTES_EN_BUILD = "votes_en_0.2"      # 0.2: disputed_with — третий голос по расхождениям
CHUNK = 1600                     # ключей в порции: после каждой порции ответы записываются
RATE = dict(C.RATE_L3, **{"gpt-6.1-terra": 0.15, "gpt-6-luna": 0.02, "gpt-6.3-astra": 2.5})      # $ за 1 000 ключей, оценка до запуска


def class_of(r: dict) -> str:
    if r['label'] == 'VALID':
        if r.get('l3') is None:
            return 'v25'
        return 'c' if r.get('l25_score') is not None and r['l25_score'] <= 10 else 'v3'
    if r['label'] == 'GREY':
        return 'g'
    return 't0' if r.get('l3') is None else 't3'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--job', default=os.path.join(ROOT, 'ops', 'votes_en_job.json'))
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--time', type=int, default=310)
    a = ap.parse_args(argv)
    t0 = time.time()
    job = json.load(open(a.job, encoding='utf-8'))
    budget = C.Budget(float(job.get('budget_usd') or 0))
    L3 = C._l3
    prompt = job.get('prompt') or L3.PROMPT
    try:
        for seed in job['seeds']:
            slug = C.slug_of(seed)
            d = os.path.join(a.out_base, f"{job['tag']}-{slug}")
            meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
            rows = [json.loads(x) for x in gzip.open(os.path.join(d, 'result.jsonl.gz'), 'rt', encoding='utf-8')]
            glue = [json.loads(x)['keyword'] for x in gzip.open(os.path.join(d, 'glue.jsonl.gz'), 'rt', encoding='utf-8')]
            cl = {r['keyword']: class_of(r) for r in rows}
            keys = sorted(set(cl) | set(glue))
            print(f"== {slug}: {dict(collections.Counter(cl.values()))}, отложено {len(glue)}")
            want = set(job['classes'])
            if 'v3' in want:
                want.add('c')
            ask = [k for k in keys if cl.get(k) in want]
            card = {'lines': meta['card_lines'], 'qualifiers': meta['qualifiers']}
            store = C.PaidStore(os.path.join(a.out_base, 'paid', slug + '.jsonl'))
            ql3 = L3.qualifier_line(meta['qualifiers'], meta['replacements'])
            ctx_of = lambda sp: 'l3:' + C.sha(sp, L3.PROMPTS[prompt], '\n'.join(meta['card_lines']), ql3, L3.REGION, L3.LANGUAGE)[:12]
            if job.get('disputed_with'):                     # третий голос: только ключи, где второе мнение против итога
                other = ctx_of(job['disputed_with'])
                ask = [k for k in ask if store.get(other, k) is not None and int(store.get(other, k)) != int(cl[k] in ('v25', 'v3', 'c'))]
                print(f"спорных между итогом и {job['disputed_with']}: {len(ask)}")
            print(f"#K {slug} {len(keys)} {C.R2.salt_of(keys)[:16]}")
            for spec in job['specs']:
                model = spec.partition(':')[0]
                ctx = ctx_of(spec)
                need = [k for k in ask if store.get(ctx, k) is None]
                rate = RATE.get(model, 1.0)
                budget.check(len(need) * rate / 1000.0, f'{slug} {spec}')
                cfg = L3.L3ConfigEN(model_spec=spec, fallback_spec='', prompt=prompt, threads=int(job.get("threads") or 48), max_retries=3, timeout=60)
                cost, errs, done, ts = 0.0, set(), 0, time.time()
                # порядок — по отпечатку, чтобы в пачке стояли разные ключи
                need.sort(key=lambda k: C.sha('ord', k))
                for i in range(0, len(need), CHUNK):
                    if time.time() - t0 > a.time:
                        print(f"время вышло: осталось {len(need) - i} — следующий запуск продолжит")
                        break
                    part = need[i:i + CHUNK]
                    got, st = L3.judge_keys(part, seed, card, None, meta['replacements'], cfg)
                    store.put(ctx, zip(part, got))
                    budget.add(st['cost_usd'], 'gemini' if model.startswith('gemini') else 'openai')
                    cost += st['cost_usd']
                    errs |= set(st['errors'])
                    done += sum(1 for g in got if g is not None)
                ans = {k: store.get(ctx, k) for k in ask}
                n = collections.Counter((cl[k], '?' if v is None else v) for k, v in ans.items())
                print(f"{spec} {prompt} ctx {ctx}: спрошено {done} из {len(need)}, готовых {len(ask) - len(need)}; ${cost:.4f}; {time.time() - ts:.0f} с; "
                      f"{ {f'{c}={v}': m for (c, v), m in sorted(n.items(), key=str)} }; {sorted(errs)[:2] or ''}", flush=True)
                line = ''.join('.' if k not in ans else '?' if ans[k] is None else str(ans[k]) for k in keys)
                C.out_lines('O', f"{slug} {spec}", line)
                sys.stdout.flush()
    finally:
        print(f"РАСХОД: ${budget.spent:.4f} " + ' '.join(f"{k} ${v:.4f}" for k, v in budget.by.items()))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
