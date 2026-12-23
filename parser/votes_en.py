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
Ответы записываются по мере прихода; работа сама останавливается по времени, следующий запуск продолжит с того же места.

На экран — числа и буквы: #O <сид> <модель> <строка> — по порядку сортировки всех ключей сида вместе с отложенными.
"""
import argparse
import collections
import gzip
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from parser import chain_run_en as C                                                    # noqa: E402

# VOTES_EN_BUILD = "votes_en_0.3"    # 0.3: пачки идут сплошным потоком
# VOTES_EN_BUILD = "votes_en_0.2"    # 0.2: disputed_with — третий голос по расхождениям
VOTES_EN_BUILD = "votes_en_0.4"      # 0.4: "pool": true — все сиды задания одним потоком (медленный ответ не держит следующий сид)
RATE = dict(C.RATE_L3, **{"gpt-6.1-terra": 0.15, "gpt-6-luna": 0.02, "gpt-6.3-astra": 2.5})      # $ за 1 000 ключей, оценка до запуска


def class_of(r: dict) -> str:
    if r['label'] == 'VALID':
        if r.get('l3') is None:
            return 'v25'
        return 'c' if r.get('l25_score') is not None and r['l25_score'] <= 10 else 'v3'
    if r['label'] == 'GREY':
        return 'g'
    return 't0' if r.get('l3') is None else 't3'


def ask_stream(seed, keys, card, repl, spec, prompt, store, ctx, deadline, threads=64, timeout=45, retries=1):
    """Все пачки сплошным потоком; каждая пачка записывается, как только пришёл ответ; после deadline новые не начинаются.
    → (сколько ключей получило ответ, расход $, ошибки)."""
    L3 = C._l3
    cfg = L3.L3ConfigEN(model_spec=spec, fallback_spec='', prompt=prompt, timeout=timeout)
    order = sorted(keys, key=lambda k: C.sha('ord', k))
    parts = [order[i:i + cfg.batch_size] for i in range(0, len(order), cfg.batch_size)]

    def one(part):
        if time.time() > deadline:
            return part, None, {'cost': 0.0, 'err': ''}
        user = L3.build_user_prompt(seed, part, card, card.get('qualifiers') or [], repl, cfg.region, cfg.language)
        ans, u = L3._ask(spec, L3.PROMPTS[prompt], user, len(part), cfg, retries)
        return part, ans, u

    done, cost, errs = 0, 0.0, collections.Counter()
    with ThreadPoolExecutor(max_workers=max(1, min(threads, len(parts) or 1))) as ex:
        for f in as_completed([ex.submit(one, p) for p in parts]):
            part, ans, u = f.result()
            cost += u['cost']
            if u.get('err'):
                errs[u['err'][:80]] += 1
            if ans is not None:
                store.put(ctx, zip(part, ans))
                done += len(part)
    return done, cost, errs


def pool_ask(job, out_base, prompt, deadline, budget):
    """Пачки всех сидов задания — в один поток. Ответы пишутся в запас каждого сида сразу."""
    L3 = C._l3
    want = set(job['classes']) | ({'c'} if 'v3' in job['classes'] else set())
    tasks, stores = [], {}
    for seed in job['seeds']:
        slug = C.slug_of(seed)
        d = os.path.join(out_base, f"{job['tag']}-{slug}")
        meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
        rows = [json.loads(x) for x in gzip.open(os.path.join(d, 'result.jsonl.gz'), 'rt', encoding='utf-8')]
        card = {'lines': meta['card_lines'], 'qualifiers': meta['qualifiers']}
        store = stores[slug] = C.PaidStore(os.path.join(out_base, 'paid', slug + '.jsonl'))
        ql3 = L3.qualifier_line(meta['qualifiers'], meta['replacements'])
        for spec in job['specs']:
            ctx = 'l3:' + C.sha(spec, L3.PROMPTS[prompt], '\n'.join(meta['card_lines']), ql3, L3.REGION, L3.LANGUAGE)[:12]
            need = sorted((r['keyword'] for r in rows if class_of(r) in want and store.get(ctx, r['keyword']) is None), key=lambda k: C.sha('ord', k))
            tasks += [(seed, slug, spec, ctx, card, meta['replacements'], need[i:i + L3.BATCH]) for i in range(0, len(need), L3.BATCH)]
    n = sum(len(t[6]) for t in tasks)
    budget.check(sum(len(t[6]) * RATE.get(t[2].partition(':')[0], 1.0) / 1000 for t in tasks), 'общий поток')
    tasks.sort(key=lambda t: C.sha('mix', t[1], t[6][0]))
    cfg = L3.L3ConfigEN(fallback_spec='', prompt=prompt, timeout=int(job.get('timeout') or 45))

    def one(t):
        seed, slug, spec, ctx, card, repl, part = t
        if time.time() > deadline:
            return t, None, {'cost': 0.0, 'err': ''}
        ans, u = L3._ask(spec, L3.PROMPTS[prompt], L3.build_user_prompt(seed, part, card, card['qualifiers'], repl, cfg.region, cfg.language), len(part), cfg, int(job.get('retries') or 1))
        return t, ans, u

    done, t1, errs = 0, time.time(), collections.Counter()
    with ThreadPoolExecutor(max_workers=int(job.get('threads') or 64)) as ex:
        for f in as_completed([ex.submit(one, t) for t in tasks]):
            t, ans, u = f.result()
            budget.add(u['cost'], 'gemini' if t[2].startswith('gemini') else 'openai')
            if u.get('err'):
                errs[u['err'][:60]] += 1
            if ans is not None:
                stores[t[1]].put(t[3], zip(t[6], ans))
                done += len(t[6])
    print(f"общий поток: ответ получен по {done} ключам из {n}; {time.time() - t1:.0f} с; {errs.most_common(2) or ''}", flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--job', default=os.path.join(ROOT, 'ops', 'votes_en_job.json'))
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--time', type=int, default=300)
    a = ap.parse_args(argv)
    t0 = time.time()
    job = json.load(open(a.job, encoding='utf-8'))
    budget = C.Budget(float(job.get('budget_usd') or 0))
    L3 = C._l3
    prompt = job.get('prompt') or L3.PROMPT
    try:
        if job.get('pool'):                                  # 0.4: сначала все ответы одним потоком, ниже — обычная печать из запаса
            pool_ask(job, a.out_base, prompt, t0 + a.time, budget)
            job = dict(job, no_ask=True)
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
                need = [k for k in ask if store.get(ctx, k) is None] if not job.get('no_ask') else []
                rate = RATE.get(model, 1.0)
                budget.check(len(need) * rate / 1000.0, f'{slug} {spec}')
                ts = time.time()
                done, cost, errs = ask_stream(seed, need, card, meta['replacements'], spec, prompt, store, ctx, t0 + a.time,
                                              int(job.get('threads') or 64), int(job.get('timeout') or 45), int(job.get('retries') or 1))
                budget.add(cost, 'gemini' if model.startswith('gemini') else 'openai')
                if done < len(need):
                    print(f"без ответа {len(need) - done}: время вышло или сбой — следующий запуск продолжит")
                ans = {k: store.get(ctx, k) for k in ask}
                n = collections.Counter((cl[k], '?' if v is None else v) for k, v in ans.items())
                print(f"{spec} {prompt} ctx {ctx}: спрошено {done} из {len(need)}, готовых {len(ask) - len(need)}; ${cost:.4f}; {time.time() - ts:.0f} с; "
                      f"{ {f'{c}={v}': m for (c, v), m in sorted(n.items(), key=str)} }; {errs.most_common(2) or ''}", flush=True)
                line = ''.join('.' if k not in ans else '?' if ans[k] is None else str(ans[k]) for k in keys)
                C.out_lines('O', f"{slug} {spec}", line)
                sys.stdout.flush()
    finally:
        print(f"РАСХОД: ${budget.spent:.4f} " + ' '.join(f"{k} ${v:.4f}" for k, v in budget.by.items()))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
