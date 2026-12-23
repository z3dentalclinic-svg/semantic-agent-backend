"""
export_en.py — итог цепочки по сиду для владельца: закрытый файл, который можно забрать через открытый журнал.

Журналы GitHub Actions публичные, ключи из прогонов в них печатать нельзя. Andrew разрешил 23.12.2026 (08:17) забирать итог через
журнал в зашифрованном виде. Итог сида собирается в один файл, сжимается и шифруется здесь, на сервере: содержимое — одноразовым
ключом AES-256, сам одноразовый ключ — открытым ключом RSA-4096 (ops/export_pub.pem). Закрытая половина ключа есть только у того,
кто собирает файл для Andrew; в репозитории её нет. На экран попадают только зашифрованные строки и числа.

Заодно сверяется полнота: все ли прогоны сида, какие есть на сервере, взяты в цепочку и все ли их ключи дошли до первой чистки.

  python -m parser.export_en --out-base /opt/fgs/prefilter_en/out        (сиды и тег — в ops/chain_en_job.json, поле "export": true)
"""
import argparse
# import base64                                              (0.1)
import collections
import glob
import gzip
import hashlib
import json
import os
import pickle
import subprocess
import sys
import tempfile
import time

_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and _extra not in sys.path:
    sys.path.append(_extra)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser.raw_count_en import KW, RUNS_ENV, run_dirs, slug_of                          # noqa: E402

# EXPORT_EN_BUILD = "export_en_0.1"    # base64: GitHub закрывал звёздочками случайное совпадение трёх букв с одним из своих секретов
# EXPORT_EN_BUILD = "export_en_0.2"    # шестнадцатеричная запись — такие совпадения невозможны
EXPORT_EN_BUILD = "export_en_0.3"      # + связка двойного ключа и повторные ответы L3
BIT = {'suffix': 1, 'prefix': 2, 'infix': 4, 'missed': 8}
WIDTH = 3000


def raw_masks(runs, dirs):
    """→ ({ключ: какие парсеры его нашли}, [числа по прогонам]). Ключи — в том же виде, что и на входе первой чистки."""
    mask, rows = {}, []
    for r in runs:
        p, _, name = r.partition('=')
        path = os.path.join(dirs[p][name], 'keywords.jsonl.gz')
        lines, uniq = 0, set()
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                m = KW.search(line, 0, 4000)
                if not m:
                    continue
                lines += 1
                uniq.add(' '.join(json.loads(m[1]).lower().split()))
        new = 0
        for k in uniq:
            if k not in mask:
                new += 1
            mask[k] = mask.get(k, 0) | BIT[p]
        try:
            total = json.load(open(os.path.join(dirs[p][name], 'meta.json'), encoding='utf-8')).get('total_keywords')
        except Exception:                                     # noqa: BLE001
            total = None
        rows.append({'parser': p, 'run': name, 'lines': lines, 'keys': len(uniq), 'new': new, 'meta_total': total})
    return mask, rows


def seal(data: bytes, pub: str) -> dict:
    with tempfile.TemporaryDirectory() as d:
        src, key, enc, kenc = (os.path.join(d, x) for x in ('d', 'k', 'e', 'ke'))
        open(src, 'wb').write(data)
        subprocess.run(['openssl', 'rand', '-hex', '-out', key, '48'], check=True)
        subprocess.run(['openssl', 'enc', '-aes-256-cbc', '-pbkdf2', '-iter', '100000', '-salt', '-md', 'sha256', '-in', src, '-out', enc, '-pass', 'file:' + key], check=True)
        subprocess.run(['openssl', 'pkeyutl', '-encrypt', '-pubin', '-inkey', pub, '-pkeyopt', 'rsa_padding_mode:oaep', '-pkeyopt', 'rsa_oaep_md:sha256', '-in', key, '-out', kenc], check=True)
        # return {'key': base64.b64encode(open(kenc, 'rb').read()).decode(), 'data': base64.b64encode(open(enc, 'rb').read()).decode()}   (0.1)
        return {'key': open(kenc, 'rb').read().hex(), 'data': open(enc, 'rb').read().hex()}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    load = lambda n: json.load(open(os.path.join(ROOT, 'ops', n), encoding='utf-8'))
    job, table = load('chain_en_job.json'), load('chain_en_seeds.json')['seeds']
    if not job.get('export'):
        return 0
    try:
        from parser.l0_run_en import _pf
        plain = _pf.plain
    except Exception:                                         # noqa: BLE001
        plain = lambda s: s
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    for seed in job['seeds']:
        t0 = time.time()
        sl = slug_of(seed)
        have = {f'{p}={n}' for p, d in dirs.items() for n in d if n.split('-', 2)[-1][:40] == sl[:40]}
        used = set(table[seed])
        mask, rows = raw_masks(table[seed], dirs)
        files = sorted(glob.glob(os.path.join(a.out_base, 'chain-cache', f'pre-{sl}-*.pkl.gz')), key=os.path.getmtime)
        with gzip.open(files[-1], 'rb') as f:
            pre = pickle.load(f)
        records, rules, n_ev, n_glue = pre['records'], pre.get('rules') or {}, len(pre['ev']), len(pre['glue'])
        cut = pre.get('cut') or []
        del pre
        out = os.path.join(a.out_base, f"{job.get('tag')}-{sl}")
        fixed = {}
        for k, m in mask.items():
            if not k.isascii():
                fixed[plain(k)] = fixed.get(plain(k), 0) | m
        src = lambda k: mask.get(k) or fixed.get(k) or 0
        rec = []
        with gzip.open(os.path.join(out, 'result.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                rec.append([o['keyword'], {'VALID': 'V', 'GREY': 'G', 'TRASH': 'T'}[o['label']], o.get('code'), src(o['keyword']), o.get('l25'), o.get('l25_score'), o.get('l3'), o.get('votes'),
                            o.get('topic'), o.get('twin'), o.get('f'), o.get('band'), o.get('mech'), o.get('types'), o.get('subtypes'), (o.get('reason') or '')[:160], o.get('double'), o.get('l3_again')])
        with gzip.open(os.path.join(out, 'glue.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                rec.append([o['keyword'], 'S', o.get('rule'), src(o['keyword']), None, None, None, None, None, None, o.get('f'), o.get('band'), None, o.get('types'), o.get('subtypes'), o.get('why') or ''])
        meta = json.load(open(os.path.join(out, 'meta.json'), encoding='utf-8'))
        by = {}
        for p, b in BIT.items():
            n = collections.Counter(r[1] for r in rec if r[3] & b)
            by[p] = {'raw': sum(1 for m in mask.values() if m & b), 'after': sum(n.values()), **{x: n[x] for x in 'VGST'}, 'only_v': sum(1 for r in rec if r[3] == b and r[1] == 'V')}
        pack = {'build': EXPORT_EN_BUILD, 'seed': seed, 'slug': sl, 'tag': job.get('tag'), 'meta': meta, 'runs': rows, 'raw_union': len(mask), 'records': records, 'rules': rules, 'by_parser': by, 'keys': rec, 'cut': cut}
        raw = json.dumps(pack, ensure_ascii=False).encode('utf-8')
        data = gzip.compress(raw, 9)
        s = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
        n = collections.Counter(r[1] for r in rec)
        nosrc = sum(1 for r in rec if not r[3])
        print(f"   снято первой чисткой с меткой настоящего запроса (для проверки глазами): {len(cut)} {dict(collections.Counter(c[1] or 'синтетика' for c in cut))}")
        print(f"== выгрузка {sl} ({EXPORT_EN_BUILD}, тег {job.get('tag')}): прогонов на сервере {len(have)}, взято {len(used)}, не взято {len(have - used)}, нет на сервере {len(used - have)}; "
              f"сырых разных {len(mask)}, на входе первой чистки {records}, после неё {n_ev} + отложено {n_glue}; в выгрузке {len(rec)}: годных {n['V']}, спорных {n['G']}, мусор {n['T']}, отложено {n['S']}; без источника {nosrc}")
        for r in rows:
            bad = '' if r['meta_total'] in (None, r['lines']) and r['lines'] else f"  !! в описи прогона {r['meta_total']}"
            print(f"   {r['parser']:6s} {r['run'][:15]}: ключей {r['keys']}, новых к предыдущим {r['new']}{bad}")
        print('   по источникам: ' + '; '.join(f"{p} сырых {b['raw']}, после чистки {b['after']}, годных {b['V']} (только он {b['only_v']})" for p, b in by.items()))
        print(f"#EK {sl} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
        for i in range(0, len(s['data']), WIDTH):
            print(f"#ED {sl} {s['data'][i:i + WIDTH]}")
        print(f"#EE {sl} {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
