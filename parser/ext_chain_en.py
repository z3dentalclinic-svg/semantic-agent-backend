"""
Ext Chain EN v0.1 — внешние ключи через ту же цепочку фильтров (Andrew 01.01.2027, 03:41: «в этой выгрузке все ключи с частотой
с ахрефса, прогони их через наши фильтры, а потом сравни с объединёнными нашими результатами парсер+планировщик»).
Что проходит фильтры: ключи выгрузки с частотой и ключи планировщика Google (out/planner/<сид>.json.gz), которых нет в сырье парсеров.
Как: штатный режим цепочки «ключи планировщика» (parser/chain_run_en.py, "extra": "planner") — фильтры и сама цепочка не меняются;
этот скрипт только подставляет ей другой список внешних ключей (в памяти процесса). Ключи парсеров уже решены прогоном n0, модели
видят только новые ключи. Выгрузка приходит закрытым списком (ops/ext_compare_en_inbox.json, зашифрован ключом сервера).
Итог — out/<метка>-<сид>/result.jsonl.gz на сервере. На экран — только числа.
"""
import argparse
import gzip
import json
import os

import parser.chain_run_en as C
from parser.merge_en import canon
from parser.planner_deep_en import unbox

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# EXT_CHAIN_EN_BUILD = 'ext_chain_en_0.1'
EXT_CHAIN_EN_BUILD = 'ext_chain_en_0.2'             # Andrew 01.01.2027, 04:18–04:26: линейка одна — частота Google. К фильтрам идут ключи выгрузки, у которых
                                                    # есть частота Google (out/research-new/volume-<сид>.json.gz) или частота самой выгрузки; уже оценённые
                                                    # ключи второй раз не оплачиваются (ответы моделей хранятся на сид)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'ext_chain_en_job.json'), encoding='utf-8'))
    box = unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox']))
    rc = 0
    for seed in job['seeds']:
        slug = C.slug_of(seed)
        # ext = [k for k, v in (box.get(seed) or {}).items() if int(v or 0) > 0]
        gv = {}
        vf = os.path.join(a.out_base, 'research-new', f'volume-{slug}.json.gz')
        if os.path.isfile(vf):
            with gzip.open(vf, 'rt', encoding='utf-8') as g:
                gv = {h: max((x or 0) for x in v) for h, v in (json.load(g).get('volume') or {}).items()}
        ext = [k for k, v in (box.get(seed) or {}).items() if int(v or 0) > 0 or gv.get(canon(k))]
        plan = []
        pf = os.path.join(a.out_base, 'planner', slug + '.json.gz')
        if os.path.isfile(pf):
            with gzip.open(pf, 'rt', encoding='utf-8') as g:
                for _name, rows in (json.load(g).get('ideas') or {}).items():
                    plan += [k for k, _v in rows]
        print(f"{EXT_CHAIN_EN_BUILD}: сид «{seed}»; ключей выгрузки {len(box.get(seed) or {})}, из них с частотой Google или выгрузки {len(ext)} "
              f"(с частотой Google {sum(1 for k in (box.get(seed) or {}) if gv.get(canon(k)))}); ключей планировщика (все страны, с повторами) {len(plan)}", flush=True)

        def extra_keys(_seed, _slug, _base, ev, _src=(plan, ext)):
            """То же, что chain_run_en.planner_extra, но список внешних ключей — планировщик и выгрузка."""
            have, out = {canon(k) for k in ev}, {}
            for src in _src:
                for k in src:
                    k = ' '.join(str(k).lower().split())
                    c = canon(k)
                    if c and c not in have:
                        have.add(c)
                        out[k] = {'band': 'живой', 'f': 0.95, 'mech': 'G', 'parsers': 0, 'sources': 0, 'note': 'планировщик Google', 'lone': 0.0, 'types': [], 'subtypes': []}
            return out

        C.planner_extra = extra_keys
        out = os.path.join(a.out_base, 'research-new')
        job_path = os.path.join(out, f'job-ext.json-{slug}')
        seeds_path = os.path.join(out, f'seeds.json-{slug}')
        cj = {'tag': job['tag'], 'extra': 'planner', 'paid': job['paid'], 'tails': True, 'rescue': True, 'new_rescue': False, 'twins': bool(job.get('twins')),
              'codes': False, 'budget_usd': float(job['budget_usd']), 'export': False, 'seeds': [seed]}
        json.dump(cj, open(job_path, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
        rc = C.main(['--job', job_path, '--seeds-file', seeds_path, '--out-base', a.out_base]) or rc
    return rc


if __name__ == '__main__':
    raise SystemExit(main())
