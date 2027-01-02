"""
Merged New EN v0.1 — объединённый результат нового сида: годные ключи парсеров и годные ключи планировщика Google
(Andrew 02.01.2027, 04:13: «обогати эти 3 сида ключами с планировщика и сохрани объединённый результат»; «дай мне очищенные ключи по пицце»).
Что входит: итог цепочки фильтров по ключам парсеров (метка n0, label VALID) и по ключам планировщика, которых в сырье парсеров нет
(метка x1, label VALID). У каждого ключа — источник (парсер; парсер и планировщик; только планировщик) и частота Google по Великобритании
(out/research-new/volume-<сид>.json.gz; если по ключу ответа нет — частота из самого ответа планировщика).
Итог сохраняется на сервере: out/research-new/merged-<сид>.json.gz. Для Andrew тот же список уходит в журнал зашифрованным
(открытый ключ ops/give_pub.pem, закрытая половина — только у того, кто собирает файл; как parser/export_en.py). На экран — только числа.
Только читает готовые итоги; сети и платных запросов нет.
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import time

from parser.export_en import WIDTH, seal
from parser.merge_en import canon
from parser.test_compare_en import slug_of

MERGED_NEW_EN_BUILD = 'merged_new_en_0.1'
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BUCKETS = (('0', 0, 0), ('10', 1, 10), ('11–50', 11, 50), ('51–100', 51, 100), ('101–1000', 101, 1000), ('от 1001', 1001, 10 ** 12))


def valid_of(base, tag, slug):
    out, n = {}, collections.Counter()
    f = os.path.join(base, f'{tag}-{slug}', 'result.jsonl.gz')
    if os.path.isfile(f):
        with gzip.open(f, 'rt', encoding='utf-8') as g:
            for line in g:
                o = json.loads(line)
                n[o.get('label')] += 1
                if o.get('label') == 'VALID':
                    out.setdefault(canon(o['keyword']), ' '.join(str(o['keyword']).split()))
    return out, n


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'merged_new_en_job.json'), encoding='utf-8'))
    country = job.get('planner_country') or 'Великобритания'
    print(f"{MERGED_NEW_EN_BUILD}: сидов {len(job['seeds'])}; ключи парсеров — метка {job['parser_tag']}, ключи планировщика — метка {job['planner_tag']}, частота — {country}")
    for seed in job['seeds']:
        slug = slug_of(seed)
        own, n_own = valid_of(a.out_base, job['parser_tag'], slug)
        ext, n_ext = valid_of(a.out_base, job['planner_tag'], slug)
        ideas = {}
        pf = os.path.join(a.out_base, 'planner', slug + '.json.gz')
        if os.path.isfile(pf):
            with gzip.open(pf, 'rt', encoding='utf-8') as g:
                for k, v in (json.load(g).get('ideas') or {}).get(country) or ():
                    ideas.setdefault(canon(k), int(v or 0))
        gv = {}
        vf = os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz')
        if os.path.isfile(vf):
            with gzip.open(vf, 'rt', encoding='utf-8') as g:
                gv = {h: max((x or 0) for x in v) for h, v in (json.load(g).get('volume') or {}).items()}
        rows, src, no_answer = [], collections.Counter(), 0
        for c, k in own.items():
            s = 'B' if c in ideas else 'P'
            v = gv.get(c)
            if v is None:
                no_answer += 1
                v = ideas.get(c, 0)
            rows.append([k, s, int(v)])
            src[s] += 1
        for c, k in ext.items():
            if c in own:
                continue
            v = gv.get(c)
            if v is None:
                no_answer += 1
                v = ideas.get(c, 0)
            rows.append([k, 'G', int(v)])
            src['G'] += 1
        rows.sort(key=lambda r: (-r[2], r[0]))
        d = os.path.join(a.out_base, 'research-new')
        f = os.path.join(d, f'merged-{slug}.json.gz')
        pack = {'seed': seed, 'when': time.strftime('%Y-%m-%d %H:%M'), 'build': MERGED_NEW_EN_BUILD, 'country': country, 'parser_tag': job['parser_tag'], 'planner_tag': job['planner_tag'],
                'sources': {'P': 'парсер', 'B': 'парсер и планировщик', 'G': 'только планировщик'}, 'columns': ['keyword', 'source', 'volume'], 'rows': rows}
        with gzip.open(f + '.tmp', 'wt', encoding='utf-8') as g:
            json.dump(pack, g, ensure_ascii=False)
        os.replace(f + '.tmp', f)
        wf = [r for r in rows if r[2] > 0]
        print(f"== {seed}: итог парсеров {dict(n_own)}; итог ключей планировщика {dict(n_ext)}; идей планировщика ({country}) {len(ideas)}, из них есть среди годных ключей парсеров {src['B']}")
        print(f"   объединено {len(rows)}: только парсер {src['P']}, парсер и планировщик {src['B']}, только планировщик {src['G']}; с частотой {len(wf)} "
              f"(парсер {sum(1 for r in wf if r[1] != 'G')}, только планировщик {sum(1 for r in wf if r[1] == 'G')}); сумма частоты {sum(r[2] for r in wf)} "
              f"(из неё только планировщик {sum(r[2] for r in wf if r[1] == 'G')}); без ответа Google о частоте {no_answer}; сохранено на сервере")
        print('   по частоте (всего / из них только планировщик): ' + '; '.join(f"{name} — {sum(1 for r in rows if lo <= r[2] <= hi)} / {sum(1 for r in rows if lo <= r[2] <= hi and r[1] == 'G')}" for name, lo, hi in BUCKETS))
        if job.get('give'):
            data = gzip.compress(json.dumps(pack, ensure_ascii=False).encode('utf-8'), 9)
            z = seal(data, os.path.join(ROOT, 'ops', 'give_pub.pem'))
            print(f"#GK {slug} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
            for i in range(0, len(z['data']), WIDTH):
                print(f"#GD {slug} {z['data'][i:i + WIDTH]}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
