"""
Test Old EN v0.1 — карта на 3000 запросов вживую на прежних сидах (Andrew 01.01.2027, 05:19: «да пожалуй нужно»): отделить подгонку
карты под прежние 13 сидов от ошибки самого тестового парсера. На архиве ответов карта давала 94,6% базы; вживую на этих сидах
тестовый парсер ещё не запускался.
База сида — закрытый список из архива en_map_pack (ops/test_old_en_inbox.json, зашифрован ключом сервера): ключи с частотой,
которые находило исследование с принятыми правилами («база», всего 10 655 на 13 сидах), все ключи с частотой в трассах («все») и те,
что находит проигрывание карты на архиве («архив»). Находки — последний прогон тестового парсера по сиду в регионе из задания.
Только читает. На экран — только числа.
"""
import argparse
import glob
import json
import os

from parser.merge_en import canon
from parser.planner_deep_en import unbox
from parser.test_compare_en import keywords, slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEST_OLD_EN_BUILD = 'test_old_en_0.1'
pct = lambda a, b: f'{100.0 * a / b:.1f}%' if b else '—'


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'test_old_en_job.json'), encoding='utf-8'))
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    tot = {k: 0 for k in ('base', 'base_live', 'base_arch', 'all', 'all_live', 'all_arch')}
    print(f"{TEST_OLD_EN_BUILD}: сидов {len(job['seeds'])}, регион {job['country']} / {job['city']}")
    for seed in job['seeds']:
        d, slug, run = box[seed], slug_of(seed), None
        for f in sorted(glob.glob(os.path.join(a.out_base, 'test-parser', f'*-{slug}', 'summary.json')), reverse=True):
            s = json.load(open(f, encoding='utf-8'))
            if list(s.get('region') or []) == [job['country'], job['city']]:
                run = (os.path.dirname(f), s)
                break
        if not run:
            print(f'{seed}: прогона тестового парсера в этом регионе нет')
            continue
        found = {canon(k) for k in keywords(os.path.join(run[0], 'found.jsonl.gz'))}
        live = {n for n, texts in d['keys'].items() if any(canon(t) in found for t in texts)}
        base, allf, arch = {str(n) for n in d['base']}, {str(n) for n in d['all']}, {str(n) for n in d['replay']}
        s = run[1]
        print(f"{seed}: {s.get('seconds')} с, запросов {s.get('sent_by_queue')} + повторов {s.get('retried')}, потеряно {s.get('lost')}, статусы {s.get('statuses')}; "
              f"БАЗА {len(base)}: вживую найдено {len(base & live)} = {pct(len(base & live), len(base))}, на архиве {len(base & arch)} = {pct(len(base & arch), len(base))}, "
              f"и там и там {len(base & live & arch)}; ВСЕ ключи с частотой {len(allf)}: вживую {len(allf & live)} = {pct(len(allf & live), len(allf))}, "
              f"на архиве {len(allf & arch)} = {pct(len(allf & arch), len(allf))}; подсказок вживую {len(found)}")
        for k, v in (('base', base), ('base_live', base & live), ('base_arch', base & arch), ('all', allf), ('all_live', allf & live), ('all_arch', allf & arch)):
            tot[k] += len(v)
    if tot['base']:
        print(f"ВСЕГО по прежним сидам: БАЗА {tot['base']}: вживую {tot['base_live']} = {pct(tot['base_live'], tot['base'])}, на архиве {tot['base_arch']} = {pct(tot['base_arch'], tot['base'])}; "
              f"ВСЕ ключи с частотой {tot['all']}: вживую {tot['all_live']} = {pct(tot['all_live'], tot['all'])}, на архиве {tot['all_arch']} = {pct(tot['all_arch'], tot['all'])}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
