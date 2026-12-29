"""
Live Judge EN v0.1 — ПЛАТНЫЙ шаг (Andrew 29.12.2026, 06:03: «делай с платными шагами… нужно проверить все теории до конца»).
Новые подсказки с частотой из второй живой проверки (parser/live_brief2_en.py: пары после сида через chrome и «дерево слов») проходят
ту же строгую проверку, которой чистилась общая база: инструкция STRICT1 из parser/reclean_en.py, та же модель, та же справка о сиде.
Ключи приходят закрытым списком (ops/live_judge_en_inbox.json, зашифрован ключом сервера). Для сверки судье дополнительно даётся выборка
ключей чистой базы (они эту проверку уже проходили). Фильтры, цепочка, её итоги, запас ответов reclean и сервис не меняются и не читаются
на запись: ответы уходят только зашифрованной выгрузкой. Потолок расхода — в ops/live_judge_en_job.json. На экран — только числа.
"""
import argparse
import collections
import json
import os
import random
import time

import filters.l3_filter_en as _l3
import parser.reclean_en as RC                                                            # регистрирует STRICT1 в памяти запуска; справка о сиде
from parser.clean_links_en import clean_keys
from parser.planner_deep_en import export, unbox
from parser.raw_count_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LIVE_JUDGE_EN_BUILD = 'live_judge_en_0.1'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'live_judge_en_job.json'), encoding='utf-8'))
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))['seeds']
    spec, cap = job['model'], float(job['budget_usd'])
    model = spec.partition(':')[0]
    rate, spent, t0 = None, 0.0, time.time()
    rnd = random.Random(31)
    print(f"{LIVE_JUDGE_EN_BUILD}; сидов {len(box)}; ключей {sum(map(len, box.values()))}; модель {spec}; потолок ${cap:.2f}", flush=True)
    tot = collections.Counter()
    for seed in sorted(box, key=lambda s: len(box[s])):
        slug = slug_of(seed)
        tag = next((t for t in ('w9', 'w8') if os.path.isfile(os.path.join(a.out_base, f"{t}-{slug}", 'result.jsonl.gz'))), None)
        card, quals, repl = RC.context(a.out_base, seed, tag)
        kp = clean_keys(a.out_base, seed)[0]
        ctrl = rnd.sample(sorted(kp), min(int(job.get('control') or 0), len(kp)))
        keys = sorted(set(box[seed])); ans_all = {}; stopped = ''
        todo = keys + [k for k in ctrl if k not in set(keys)]
        for i in range(0, len(todo), 640):
            part = todo[i:i + 640]
            est = len(part) * (rate if rate is not None else RC.RATE.get(model, 0.4)) / 1000.0
            if spent + est * 1.15 > cap:
                stopped = f"потолок: потрачено ${spent:.2f} из ${cap:.2f}"
                break
            cfg = _l3.L3ConfigEN(model_spec=spec, fallback_spec='', prompt='strict1', threads=int(job.get('threads') or 32))
            ans, st = _l3.judge_keys(part, seed, card, quals, repl, cfg)
            cost = float(st.get('cost_usd') or 0); spent += cost
            got = sum(1 for x in ans if x is not None)
            if got:
                rate = max(rate or 0.0, cost / got * 1000.0)
            for k, x in zip(part, ans):
                ans_all[k] = x
            if got * 2 < len(part):
                stopped = f"модель перестала отвечать: ответов {got} из {len(part)}; {str(st.get('errors') or '')[:120]}"
                break
        c = collections.Counter('оставлено' if ans_all.get(k) == 1 else 'удалено' if ans_all.get(k) == 0 else 'нет ответа' for k in keys)
        cc = collections.Counter('оставлено' if ans_all.get(k) == 1 else 'удалено' if ans_all.get(k) == 0 else 'нет ответа' for k in ctrl)
        tot.update(c)
        print(f"== {slug} ({tag}): новых подсказок {len(keys)}: {dict(c)}; сверка на ключах чистой базы ({len(ctrl)}): {dict(cc)}; всего ${spent:.4f}; {time.time() - t0:.0f} с", flush=True)
        export(f'lj-{slug}', {'seed': seed, 'model': spec, 'a': {k: ans_all.get(k) for k in keys}, 'ctrl': dict(cc)})
        if stopped:
            print(f"ОСТАНОВЛЕНО — {stopped}", flush=True)
            break
    print(f"ИТОГ: {dict(tot)}; РАСХОД ${spent:.4f} из ${cap:.2f}; {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
