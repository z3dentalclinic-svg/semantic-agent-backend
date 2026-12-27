"""
Deep Prefix EN v0.1 — ОТДЕЛЬНЫЙ опытный запуск (решение Andrew 27.12.2026, 02:27: «сделай это как отдельный запуск и прогони
несколько операторов с этим положением курсора»). Карта префикса, парсеры и сервис не меняются.

Вопрос опыта. Карта префикса перед сидом печатает одну и две буквы. Google отдаёт не больше 15 подсказок на запрос, и часть
ключей видна только с третьей буквы («hay│ solicitors london»). Сколько ключей мы теряем и какой оператор их возвращает,
если курсор стоит сразу после напечатанного.

Что отправляется (курсор всегда сразу после букв):
  tri        "LLL S"      третья буква — только у тех пар, где chrome в прогоне префикса вернул полный список (15 из 15 на эту пару)
  four       "LLLL S"     четвёртая буква — только у троек, где список снова полный (второй проход)
  tri@…      то же с другими записями сида из задания (alt_seeds)
  операторы на полных парах: star "LL * S", gap "LL␣␣S", glued "LL* S", tail_star "LL S *", tail_sp "LL S␣", pair@… (alt_seeds),
  yt (client=youtube, ds=yt), serp (client=gws-wiz-serp, pq=сид)
Агенты: chrome, firefox, safari, chrome-omni, gws-wiz, chrome-phone; yt и serp идут один раз.

Отправка — MissedParserEN без изменений (тот же пул, темп, смена соединений, остановка по сбоям); подменяется только карта,
как в keycheck_endpoint_en. Задание — ops/deep_prefix_en_job.json. На экран — числа; ключи — зашифрованной выгрузкой.
"""
import argparse
import asyncio
import collections
import glob
import gzip
import hashlib
import json
import os
import re
import time

from parser.export_en import WIDTH, seal
from parser.missed_generator_en import MissedQueryEN, SeedAnalysis
from parser.missed_parser_en import MissedParserEN, PARSER_BUILD

DEEP_PREFIX_BUILD = "deep_prefix_en_0.1"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RUNS_ENV = {'suffix': 'SUFFIX_EN_RUNS_DIR', 'prefix': 'PREFIX_EN_RUNS_DIR', 'infix': 'INFIX_EN_RUNS_DIR', 'missed': 'MISSED_EN_RUNS_DIR'}
ABC = 'abcdefghijklmnopqrstuvwxyz'
FULL = 15                                                   # столько подсказок отдаёт chrome, больше не бывает
norm = lambda s: ' '.join(str(s).lower().split())


class MapGen:
    """Готовый список запросов вместо карты генератора."""

    def __init__(self, seed, queries):
        self.seed, self.queries = seed, queries

    def generate(self, seed, **_kw):
        w = self.seed.split()
        return SeedAnalysis(seed=self.seed, words=w, word_count=len(w)), list(self.queries)

    def summary(self, analysis, queries):
        return {"seed": self.seed, "build": DEEP_PREFIX_BUILD, "total_generated": len(queries), "active": len(queries), "blocked": 0,
                "by_type": dict(collections.Counter(q.suffix_type for q in queries)), "blocked_details": [], "word_count": analysis.word_count}

    def human_session_queries(self, *a, **k):
        return []

    def mobile_block_queries(self, *a, **k):
        return []


def is_full(typed, results):
    """Полный список: 15 подсказок и все начинаются с напечатанного."""
    return len(results) >= FULL and all(norm(r).startswith(typed) for r in results)


def q_(typed, query, form, client=None, params=None):
    return MissedQueryEN(query=query, suffix_val=typed, suffix_label=f"dp|{form}|{typed}", suffix_type="DP", priority=1, markers=["deep_prefix"],
                         cp_override=len(typed), variant=form, agents=("chrome",) if client else ("chrome", "firefox"), seed_variant=form,
                         morph_kind=form, client_override=client, extra_params=params, side="pfx", variant_text="", cp_tag=f"start+{len(typed)}")


def first_pass(seed, pairs, alt):
    out = []
    for p in pairs:
        for c in ABC:
            out.append(q_(p + c, f"{p}{c} {seed}", "tri"))
            out += [q_(p + c, f"{p}{c} {a}", f"tri@{a}") for a in alt]
        out += [q_(p, f"{p} * {seed}", "star"), q_(p, f"{p}  {seed}", "gap"), q_(p, f"{p}* {seed}", "glued"),
                q_(p, f"{p} {seed} *", "tail_star"), q_(p, f"{p} {seed} ", "tail_sp")]
        out += [q_(p, f"{p} {a}", f"pair@{a}") for a in alt]
        out += [q_(p, f"{p} {seed}", "yt", "youtube", {"ds": "yt"}), q_(p, f"{p} {seed}", "serp", "gws-wiz-serp", {"pq": seed})]
    return out


def full_pairs(run_dir):
    """Пары букв, на которые chrome вернул полный список в прогоне префикса."""
    pairs, seen = [], 0
    with gzip.open(os.path.join(run_dir, 'trace.jsonl.gz'), 'rt', encoding='utf-8') as f:
        for line in f:
            if '"PBG"' not in line or '"agent": "chrome"' not in line:
                continue
            t = json.loads(line)
            if t.get('suffix_type') == 'PBG' and t.get('agent') == 'chrome' and t.get('status') in ('ok', 'empty'):
                seen += 1
                if is_full(t['suffix_val'], t.get('results') or []):
                    pairs.append(t['suffix_val'])
    return sorted(set(pairs)), seen


def raw_keys(runs):
    """Все ключи сырья пяти прогонов сида → каким парсером найдены."""
    raw = {}
    for item in runs:
        p, name = item.split('=', 1)
        with gzip.open(os.path.join(os.environ[RUNS_ENV[p]], name, 'keywords.jsonl.gz'), 'rt', encoding='utf-8') as f:
            for line in f:
                m = re.match(r'\{"keyword": ("(?:[^"\\]|\\.)*")', line)
                raw.setdefault(norm(json.loads(m[1]) if m else json.loads(line)['keyword']), set()).add(p)
    return raw


def busy():
    """Идёт ли прогон EN-парсеров: пул адресов один."""
    out = []
    for p, env in RUNS_ENV.items():
        for path in glob.glob(os.path.join(os.environ.get(env, ''), '*', 'meta.json')):
            if time.time() - os.path.getmtime(path) < 6 * 3600:
                try:
                    if json.load(open(path, encoding='utf-8')).get('status') == 'running':
                        out.append(p)
                except Exception:                             # noqa: BLE001
                    pass
    return out


async def send(seed, queries, job, tempo):
    parser = MissedParserEN()
    parser.generator = MapGen(seed, queries)
    return await parser.parse(seed, country=job['country'], language='en', city=job.get('city'), include_experiments=False, include_human=False,
                              include_mobile=False, include_extra_agents=True, extra_agents=tuple(job['extra_agents']), **tempo)


def rows_of(pr):
    out = []
    for t in pr.trace:
        lab = str(t.get('suffix_label') or '')
        if not lab.startswith('dp|'):
            continue
        _, form, typed = lab.split('|', 2)
        meta = t.get('meta') or []
        subs = [(m[1] if isinstance(m, (list, tuple)) and len(m) > 1 else None) or [] for m in meta]
        out.append({'agent': t.get('agent'), 'form': form, 'typed': typed, 'q': t.get('query_sent'), 'st': t.get('status'),
                    'res': [str(x) for x in (t.get('results') or [])], 'sub': subs})
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'deep_prefix_en_job.json'), encoding='utf-8'))
    b = busy()
    if b:
        print('идёт прогон EN-парсеров:', b, '— останов'); return 1
    try:
        from parser.missed_endpoint_en import _proven_tempo
        tempo = _proven_tempo()
    except Exception as e:                                    # noqa: BLE001
        tempo = {"stage_pause": (0.35, 0.40), "abort_fail_share": 0.03}
        print('темп по умолчанию:', type(e).__name__)
    seed, t0 = job['seed'], time.time()
    pre = [r.split('=', 1)[1] for r in job['runs'] if r.startswith('prefix=')][0]
    pairs, seen = full_pairs(os.path.join(os.environ['PREFIX_EN_RUNS_DIR'], pre))
    raw = raw_keys(job['runs'])
    print(f"{DEEP_PREFIX_BUILD}, отправка {PARSER_BUILD}; страна {job['country']}; пар у chrome {seen}, полных {len(pairs)}; ключей в сырье {len(raw)}", flush=True)
    if job.get('pairs_max'):
        pairs = pairs[:job['pairs_max']]
    rows, health = [], []
    for step in (1, 2):
        if step == 1:
            qs = first_pass(seed, pairs, job.get('alt_seeds') or [])
        else:
            tri = sorted({r['typed'] for r in rows if r['form'] == 'tri' and r['agent'] in ('chrome', 'chrome-phone') and is_full(r['typed'], r['res'])})
            print(f"полных троек: {len(tri)} — {' '.join(tri)}")
            qs = [q_(x + c, f"{x}{c} {seed}", "four") for x in tri for c in ABC]
        if not qs:
            continue
        pr = asyncio.run(send(seed, qs, job, tempo))
        new = rows_of(pr)
        rows += new
        seq = (pr.health or {}).get('sequential') or {}
        health.append({'pass': step, 'queries': len(qs), 'requests': len(new), 'status': dict(collections.Counter(r['st'] for r in new)), 'aborted': seq.get('aborted')})
        print(f"проход {step}: запросов карты {len(qs)}, отправлено {len(new)}, ответы {health[-1]['status']}, остановка {seq.get('aborted')}; {time.time() - t0:.0f} с", flush=True)
        if seq.get('aborted'):
            break
    # ключ → где найден
    keys = {}
    for r in rows:
        for i, k in enumerate(r['res']):
            o = keys.setdefault(norm(k), {'by': set(), 'sub': set()})
            o['by'].add((r['form'], r['agent']))
            o['sub'].update(str(x) for x in (r['sub'][i] if i < len(r['sub']) else []))
    fresh = {k for k in keys if k not in raw}
    print(f"разных ключей {len(keys)}, из них нет в сырье {len(fresh)}")
    print('форма / агент: запросов, разных ключей, новых к сырью, новых только у неё')
    group = collections.defaultdict(set)
    for k, o in keys.items():
        for f, ag in o['by']:
            group[('форма', f)].add(k); group[('агент', ag)].add(k)
    sent = collections.Counter(('форма', r['form']) for r in rows) + collections.Counter(('агент', r['agent']) for r in rows)
    for g, ks in sorted(group.items()):
        ix = 0 if g[0] == 'форма' else 1
        only = sum(1 for k in ks & fresh if {x[ix] for x in keys[k]['by']} == {g[1]})
        print(f"  {g[0]} {g[1]:28s} {sent[g]:6d} {len(ks):6d} {len(ks & fresh):6d} {only:6d}")
    pack = {'build': DEEP_PREFIX_BUILD, 'job': job, 'pairs': pairs, 'health': health,
            'keys': [[k, sorted('/'.join(x) for x in o['by']), sorted(o['sub']), sorted(raw.get(k, ()))] for k, o in sorted(keys.items())]}
    name = f"deep-prefix-{job['tag']}"
    with gzip.open(os.path.join(a.out_base, name + '.trace.jsonl.gz'), 'wt', encoding='utf-8') as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + '\n')
    data = gzip.compress(json.dumps(pack, ensure_ascii=False).encode('utf-8'), 9)
    s = seal(data, os.path.join(ROOT, 'ops', 'export_pub_deep_prefix.pem'))
    print(f"#EK {name} {hashlib.sha256(data).hexdigest()} {len(data)} {s['key']}")
    for i in range(0, len(s['data']), WIDTH):
        print(f"#ED {name} {s['data'][i:i + WIDTH]}")
    print(f"#EE {name} {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
