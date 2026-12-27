"""
Planner Verify EN v0.1 — ОТДЕЛЬНЫЙ ночной ЗАМЕР (Andrew 27.12.2026, 03:39: «тестируй каждую гипотезу»). В ключи сервиса ничего не попадает.
Вопрос: сколько фраз «подсказка без города + город» имеют ненулевую частоту у самого Google (generateKeywordHistoricalMetrics, 4 года).
Контроль — те же подсказки с чужим для них хвостом, чтобы видеть, не раздаёт ли Google частоту чему угодно.
"""
import argparse
import asyncio
import gzip
import importlib.util
import json
import os
import random
import re
import sys
import time

from parser.deep_prefix_en import ROOT, norm, raw_keys
from parser.planner_deep_en import clip, export, fit, metrics, two


async def run(job, mod, sets):
    import httpx
    out = {}
    async with httpx.AsyncClient(timeout=120) as client:
        lang = await mod._lang_constant(client, 'en')
        for c in job['countries']:
            geo = await mod._geo_constant(client, c)
            for nm, ks in sets.items():
                t0, m = time.time(), {}
                for i in range(0, len(ks), 5000):
                    try:
                        m.update(await metrics(mod, client, geo, lang, ks[i:i + 5000], job['years']))
                    except Exception as e:                    # noqa: BLE001
                        print('ошибка', clip(e))
                hit = {k: m[k] for k in ks if m.get(k, [0, 0])[1] > 0 or m.get(k, [0, 0])[0] > 0}
                out[f'{c}|{nm}'] = hit
                print(f"{c} «{nm}»: фраз {len(ks)}, ответ есть {sum(k in m for k in ks)}, с поисками {len(hit)}; {time.time() - t0:.0f} с", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_verify_en_job.json'), encoding='utf-8'))
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    if not mod.is_configured():
        print('планировщик на сервере выключен'); return 1
    known, base = {k for k in map(norm, raw_keys(job['runs'])) if two(k)}, set()
    for v in ('with', 'without'):
        with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-{v}.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
            for line in f:
                for k in map(norm, json.loads(line)['res']):
                    if two(k):
                        known.add(k)
                    elif v == 'without' and 'solicitor' in k and re.fullmatch(r"[a-z0-9&'/ .-]+", k):
                        base.add(k)
    glue = sorted({f'{k} london' for k in base if fit(f'{k} london')} - known)
    mid = sorted({re.sub(r'\b(solicitors?) in (.+)$', r'\1 in \2 london', k) for k in base if re.search(r'\bsolicitors? in .+$', k)} - known - set(glue))
    rnd = random.Random(7); pick = rnd.sample(glue, min(job['control'], len(glue)))
    ctrl = sorted(k[:-len('london')] + rnd.choice(job['far']) for k in pick)
    print(f"подсказок без города {len(base)}, кандидатов {len(glue)}, из них нет среди известных", flush=True)
    out = asyncio.run(run(job, mod, {'с городом': glue, 'та же выборка с городом': pick, 'контроль: чужой город': ctrl, 'известные': sorted(k for k in known if fit(k))}))
    export(f"planner-verify-{job['tag']}", out)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
