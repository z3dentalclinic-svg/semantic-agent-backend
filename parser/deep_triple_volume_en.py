"""
Частота новых ключей опыта deep_triple_en (вариант с городом): ключи со словами solicitor и london, которых не было в сырье пяти прогонов.
Модуль планировщика сервиса только читается, запросы бесплатны. На экран — числа, ключи — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import gzip
import hashlib
import importlib.util
import json
import os
import sys

from parser.deep_prefix_en import ROOT, norm, raw_keys
from parser.export_en import WIDTH, seal


async def ask(mod, keys, country):
    out = {}
    for i in range(0, len(keys), 500):
        r = await mod.planner_metrics(keys[i:i + 500], country, 'en')
        if r.get('error'):
            print('ошибка пачки', i, str(r['error'])[:120])
        out.update({k: v.get('volume') for k, v in (r.get('metrics') or {}).items()})
        await asyncio.sleep(1.2)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'deep_triple_en_job.json'), encoding='utf-8'))
    raw, keys = raw_keys(job['runs']), set()
    with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['tag']}-with.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
        for line in f:
            keys.update(k for k in map(norm, json.loads(line)['res']) if 'solicitor' in k and 'london' in k and k not in raw)
    keys = sorted(k for k in keys if len(k) <= 80 and len(k.split()) <= 10)
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    res = {}
    for c in ('gb', 'ie'):
        res[c] = asyncio.run(ask(mod, keys, c))
        print(f"{c}: спрошено {len(keys)}, ответ по {len(res[c])}, с частотой {sum(bool(v) for v in res[c].values())}", flush=True)
    data = gzip.compress(json.dumps({'keys': keys, **res}, ensure_ascii=False).encode('utf-8'), 9)
    z, name = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem')), f"deep-triple-volume-{job['tag']}"
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED {name} {z['data'][i:i + WIDTH]}")
    print(f"#EE {name}", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
