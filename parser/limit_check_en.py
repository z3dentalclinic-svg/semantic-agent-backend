"""Limit Check EN v0.2 — проверка без сети перед живыми прогонами: тот же код, те же права и папки, что у настоящего запуска, но вместо Google отвечает
заглушка. Проходит короткая попытка живого сравнения (карта и карта + деление) и чтение закрытого списка для блока heads. В Google ничего не уходит.
На экран — только числа. Папки проверки удаляются."""
import argparse
import asyncio
import json
import os
import random
import shutil

import parser.limit_live_en as L
import parser.limit_mix_en as M
import parser.suffix_parser_en as SUF
from parser.send_pool_en import SEND_POOL_EN_BUILD, get_sender


def stub():
    rnd = random.Random(1)
    words = ['best food', 'same day', 'grocery', 'meal', 'cheap', 'local parcel', 'flower', 'coffee', 'gas', 'wine']

    async def f(self, query, country, language, client, google_client='firefox', cursor_position=None, uule=None, extra_params=None, ua_family=None, extra_headers=None):
        await asyncio.sleep(0.01)
        out = SUF._Suggestions()
        cp = len(query) if cursor_position is None else cursor_position
        for i in range(rnd.choice([3, 15, 15]) if google_client == 'chrome' else 8):
            out.append(f"{query[:cp]}{rnd.choice('aeiou')}{rnd.choice(words)} {i} {query[cp:]}".strip()); out.meta.append([0, [], None])
        return out, 'ok', 200
    return f


async def work(a):
    job = json.load(open(os.path.join(L.ROOT, 'ops', 'limit_live_en_job.json'), encoding='utf-8'))
    mix = json.load(open(os.path.join(L.ROOT, 'ops', 'limit_mix_en_job.json'), encoding='utf-8'))
    SUF.SuffixParserEN.fetch_suggestions_ex = stub()
    st = get_sender().status()
    print(f"{L.LIMIT_LIVE_EN_BUILD}, {M.LIMIT_MIX_EN_BUILD}, {SEND_POOL_EN_BUILD}: адресов {st['ips']}, живых {st['alive']}, общий счётчик {st['shared_counter']}; пул: {L.pool_free(a.out_base) or 'свободен'}", flush=True)
    seed = mix['runs'][0]['seed']
    rc = await M.work({**mix, 'tag': 'check', 'pause': 0, 'runs': [{'mode': 'map', 'seed': seed, 'limit': 150}, {'mode': 'deep', 'seed': seed, 'limit': 300}]}, a.out_base)
    print('сравнение: код', rc, flush=True)

    async def send(name, reqs):
        return [(r, 'ok', [r.query], [''], 'ip') for r in reqs], None
    rc = await L.work({**job, 'tag': 'check', 'seeds': [{'seed': seed, 'plan': ['heads']}]}, os.path.join(a.out_base, 'limit-live', 'check'), send)
    print('разбор: код', rc, flush=True)
    for d in ('limit-mix', 'limit-live'):
        shutil.rmtree(os.path.join(a.out_base, d, 'check'), ignore_errors=True)
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
