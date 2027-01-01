"""Limit Check EN v0.1 — проверка без сети перед живым разбором: код грузится в окружении сервера, отправитель видит адреса и файл счётчиков,
выгрузка шифруется. В Google ничего не уходит. На экран — только числа."""
import argparse
import asyncio
import json
import os
import time

import parser.limit_live_en as L
import parser.limit_mix_en as M
import parser.test_parser_en as T
from parser.send_pool_en import SEND_POOL_EN_BUILD, get_sender


async def work(a):
    job = json.load(open(os.path.join(L.ROOT, 'ops', 'limit_live_en_job.json'), encoding='utf-8'))
    L.google(job)
    s = get_sender()
    st = s.status()
    print(f"{L.LIMIT_LIVE_EN_BUILD}, {M.LIMIT_MIX_EN_BUILD}, {SEND_POOL_EN_BUILD}: адресов {st['ips']}, живых {st['alive']}, отдыхают {len(st['resting'])}, общий счётчик {st['shared_counter']}, потолок {st['capacity']} запр./с")
    print('пул:', L.pool_free(a.out_base) or 'свободен')
    t = time.time(); MD = T.map_data(); seed = job['seeds'][0]['seed']
    R = T.requests_from_generators(T.ROOT, seed, MD['links']); q = M.MixQueue(seed, R, MD['tables'], MD['rules'], 3000)
    b = q.next_batch()
    print(f"карта: запросов {len(R)}, кандидатов {len(q.R)}, первые {len(b)} выбраны; {time.time() - t:.1f} с")
    L.export('check', {'ok': 1})
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    return asyncio.run(work(ap.parse_args(argv)))


if __name__ == '__main__':
    raise SystemExit(main())
