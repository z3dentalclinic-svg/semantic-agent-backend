"""
Planner Deep EN v0.1 — ОТДЕЛЬНЫЙ ночной опыт (Andrew 27.12.2026, 03:39). Глубокий обход планировщика Google: какие реальные запросы со
словами сида он отдаёт, если спрашивать не одним словом, а тысячами разных затравок. Ничего не склеивается: ключ засчитан, только если его
вернул сам планировщик. Затравки:
  serv1 / serv5  «слово solicitor(s)» из подсказок без города, у которых есть частота (по одной и по пять в запросе)
  lon1           живые ключи с городом из подсказок, по одному
  new1           ключи, которые планировщик нашёл в этом опыте
Расход делится по отдаче: каждые 30 обращений источник с лучшим приростом получает следующую порцию. Состояние — на сервере, запуск продолжает.
Дополнительно: пара ключей RSA для закрытой передачи списков на сервер (открытая половина печатается) и замер частоты закрытого списка.
Модуль сервиса только читается, запросы бесплатны. На экран — числа, ключи — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import gzip
import hashlib
import importlib.util
import json
import os
import random
import re
import subprocess
import sys
import time

from parser.deep_prefix_en import ROOT, norm, raw_keys
from parser.export_en import WIDTH, seal

two = lambda k: 'solicitor' in k and 'london' in k
fit = lambda k: len(k) <= 80 and len(k.split()) <= 10
clip = lambda e: re.sub(r'\d[\d-]{5,}', '…', f"{type(e).__name__}: {e}")[:200]


def export(name, obj):
    data = gzip.compress(json.dumps(obj, ensure_ascii=False).encode('utf-8'), 9)
    z = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem'))
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
    for i in range(0, len(z['data']), WIDTH):
        print(f"#ED {name} {z['data'][i:i + WIDTH]}")
    print(f"#EE {name}", flush=True)


def box(d):
    """Пара ключей: закрытая половина не покидает сервер."""
    k = os.path.join(d, 'inbox.pem')
    if not os.path.isfile(k):
        old = os.umask(0o077)
        subprocess.run(['openssl', 'genpkey', '-algorithm', 'RSA', '-pkeyopt', 'rsa_keygen_bits:3072', '-out', k], check=True, capture_output=True)
        os.umask(old)
    print(subprocess.run(['openssl', 'pkey', '-in', k, '-pubout'], check=True, capture_output=True, text=True).stdout, flush=True)
    return k


def unbox(k, path):
    """Файл из ops/: {'ek': hex, 'ed': hex} → объект."""
    j = json.load(open(path, encoding='utf-8'))
    d = os.path.dirname(k); f = lambda x: os.path.join(d, 'inbox.' + x)
    open(f('ek'), 'wb').write(bytes.fromhex(j['ek'])); open(f('ed'), 'wb').write(bytes.fromhex(j['ed']))
    subprocess.run(['openssl', 'pkeyutl', '-decrypt', '-inkey', k, '-pkeyopt', 'rsa_padding_mode:oaep', '-pkeyopt', 'rsa_oaep_md:sha256', '-in', f('ek'), '-out', f('k')], check=True)
    subprocess.run(['openssl', 'enc', '-d', '-aes-256-cbc', '-pbkdf2', '-iter', '100000', '-md', 'sha256', '-in', f('ed'), '-out', f('o'), '-pass', 'file:' + f('k')], check=True)
    o = json.loads(gzip.decompress(open(f('o'), 'rb').read()))
    for x in ('ek', 'ed', 'k', 'o'):
        os.remove(f(x))
    return o


async def metrics(mod, client, geo, lang, keys, years=None):
    out = {}
    for i in range(0, len(keys), 5000):
        body = {'keywords': keys[i:i + 5000], 'keywordPlanNetwork': 'GOOGLE_SEARCH', 'language': lang, 'geoTargetConstants': [geo]}
        if years:
            body['historicalMetricsOptions'] = {'yearMonthRange': years}
        d = await mod._post(client, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)
        for it in d.get('results') or []:
            m = it.get('keywordMetrics') or {}
            v = mod._metric_row(m).get('volume')
            peak = max([int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []] or [0])
            for t in [it.get('text') or ''] + list(it.get('closeVariants') or []):
                out[norm(t)] = [v or 0, peak]
    return out


async def run(job, mod, st, d, serv, lon, known, inbox):
    import httpx
    t0, extra = time.time(), {}
    async with httpx.AsyncClient(timeout=90) as client:
        geo, lang = await mod._geo_constant(client, job['country']), await mod._lang_constant(client, 'en')
        if inbox:
            for years, nm in ((None, 'год'), (job['years'], '4 года')):
                for part, ks in inbox.items():
                    m = await metrics(mod, client, geo, lang, [k for k in ks if fit(k)], years)
                    hit = [m.get(norm(k), [0, 0]) for k in ks]
                    extra[f'{part}|{nm}'] = {k: h for k, h in zip(ks, hit)}
                    print(f"закрытый список «{part}», {nm}: ключей {len(ks)}, ответ есть по {sum(norm(k) in m for k in ks)}, с частотой {sum(h[0] > 0 for h in hit)}, "
                          f"хоть в одном месяце были поиски {sum(h[1] > 0 for h in hit)}", flush=True)
        if 'serv' not in st:
            m = await metrics(mod, client, geo, lang, serv)
            st['serv'] = sorted((k for k in serv if m.get(k, [0])[0] > 0), key=lambda k: (-m[k][0], k))
            print(f"заготовок «слово solicitor(s)» {len(serv)}, с частотой {len(st['serv'])}", flush=True)
        st.setdefault('found', {}); st.setdefault('used', {}); st.setdefault('calls', 0); st.setdefault('yield', {})
        used = {k: set(v) for k, v in st['used'].items()}
        src = {'serv1': (st['serv'], 1), 'serv5': (st['serv'][::-1], 5), 'lon1': (lon, 1), 'new1': (None, 1)}
        errors, log = [], []
        arms = list(src)
        while time.time() - t0 < job['limit_s']:
            order = sorted(arms, key=lambda a: -(st['yield'].get(a, 99)))
            arm = None
            for a in order:
                pool = src[a][0] if src[a][0] is not None else [k for k, v in st['found'].items() if v[2]]
                u = used.setdefault(a, set())
                todo = [k for k in pool if k not in u][:30 * src[a][1]]
                if todo:
                    arm = a; break
            if not arm or (st['yield'].get(arm, 99) < job['min_yield']):
                print('прирост ниже порога или затравки кончились'); break
            n = src[arm][1]; before = sum(v[2] for v in st['found'].values()); calls = 0
            for i in range(0, len(todo), n):
                x = todo[i:i + n]; used[arm].update(x); calls += 1
                try:
                    r = await mod._post(client, "customers/%s:generateKeywordIdeas" % mod._customer_id(), {
                        'keywordPlanNetwork': 'GOOGLE_SEARCH', 'pageSize': 10000, 'language': lang, 'geoTargetConstants': [geo], 'keywordSeed': {'keywords': x}})
                except Exception as e:                        # noqa: BLE001
                    errors.append(clip(e))
                    if len(errors) > 20 or 'EXHAUSTED' in errors[-1]:
                        print('останов по ошибкам:', sorted(set(errors))[:3]); return st, extra, log, errors
                    continue
                for it in r.get('results') or []:
                    t = norm(it.get('text') or '')
                    if two(t) and t not in st['found']:
                        st['found'][t] = [arm, mod._metric_row(it.get('keywordIdeaMetrics')).get('volume') or 0, int(t not in known)]
            gain = sum(v[2] for v in st['found'].values()) - before
            st['yield'][arm] = round(gain / max(calls, 1), 3); st['calls'] += calls
            log.append([arm, calls, gain])
            if len(log) % 5 == 0:
                print(f"{time.time() - t0:.0f} с: обращений {st['calls']}, ключей с обоими словами {len(st['found'])}, новых {sum(v[2] for v in st['found'].values())}, отдача {st['yield']}", flush=True)
            st['used'] = {k: sorted(v) for k, v in used.items()}
        st['used'] = {k: sorted(v) for k, v in used.items()}
    return st, extra, log, errors


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'planner_deep_en_job.json'), encoding='utf-8'))
    d = os.path.join(a.out_base, 'planner_deep'); os.makedirs(d, mode=0o700, exist_ok=True)
    key = box(d)
    sp = importlib.util.spec_from_file_location('kp_service', os.path.join(a.app, 'utils', 'keyword_planner.py'))
    mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    if not mod.is_configured():
        print('планировщик на сервере выключен'); return 1
    inbox = unbox(key, os.path.join(ROOT, job['inbox'])) if job.get('inbox') else {}
    lon, serv, known = set(), set(), set(raw_keys(job['runs']))
    for v in ('with', 'without'):
        with gzip.open(os.path.join(a.out_base, f"deep-triple-{job['src']}-{v}.trace.jsonl.gz"), 'rt', encoding='utf-8') as f:
            for line in f:
                for k in map(norm, json.loads(line)['res']):
                    if two(k):
                        known.add(k)
                        if fit(k):
                            lon.add(k)
                    elif v == 'without' and fit(k) and re.fullmatch(r"[a-z&' .-]+ solicitors?", k):
                        serv.add(k)
    lon = sorted(lon); random.Random(3).shuffle(lon)
    f = os.path.join(d, f"{job['tag']}.state.json")
    st = json.load(open(f, encoding='utf-8')) if os.path.isfile(f) and not job.get('fresh') else {}
    print(f"известных ключей {len(known)}, с городом {len(lon)}, заготовок {len(serv)}; продолжение: {bool(st)}", flush=True)
    st, extra, log, errors = asyncio.run(run(job, mod, st, d, sorted(serv), lon, known, inbox))
    json.dump(st, open(f + '.tmp', 'w', encoding='utf-8'), ensure_ascii=False); os.replace(f + '.tmp', f)
    print(f"итого обращений {st['calls']}, ключей {len(st['found'])}, новых {sum(v[2] for v in st['found'].values())}, с частотой {sum(v[2] and v[1] > 0 for v in st['found'].values())}; ошибок {len(errors)} {sorted(set(errors))[:3]}")
    export(f"planner-deep-{job['tag']}", {'found': st['found'], 'serv_n': len(st['serv']), 'log': log, 'extra': extra, 'errors': errors[:20]})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
