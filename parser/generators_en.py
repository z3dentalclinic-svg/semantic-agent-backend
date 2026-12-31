# -*- coding: utf-8 -*-
"""Запросы четырёх генераторов EN-парсера → общий список для очереди. Сети нет: генераторы и функции имён берутся из репозитория (ветка en-prefilter, проверено на 7a0c10e от 31.12.2026: suffix_en_0.4, prefix_en_0.8, infix_en_0.7, missed_en_0.1).

    links = [r['link'] for r in csv.DictReader(open('map_links_en.csv', encoding='utf-8-sig')) if r['role'] == 'map']
    requests = requests_from_generators(ПУТЬ_К_РЕПОЗИТОРИЮ, seed, links, live_gaps)          # live_gaps — живые места инфикса после пробы; None — все места
    q = RequestQueue(seed, requests, MapTables.load(папка), rules, limit)
    ...отправлять request.source агентом request.agent

    python3 generators_en.py ПУТЬ/semantic-agent-backend ПУТЬ/en_map_pack                    # сверка с трассами: сколько запросов карты строят генераторы"""
import dataclasses, gc, importlib, sys
# from request_queue_en import Request        (как в архиве karta_EN; в репозитории файл лежит в parser/)
try:
    from parser.request_queue_en import Request
except ImportError:
    from request_queue_en import Request

AGENTS, ABC, DIGITS = ('chrome', 'firefox', 'safari'), 'abcdefghijklmnopqrstuvwxyz', '0123456789'
CLASSES = {'suffix': ('SuffixGeneratorEN', 'SuffixQuery'), 'prefix': ('PrefixGeneratorEN', 'PrefixQuery'), 'infix': ('InfixGeneratorEN', 'InfixQueryEN'), 'missed': ('MissedGeneratorEN', 'MissedQueryEN')}
PAIR_LINK = 'suffix\tfirefox\tX_BG\tbigram\tnocp'                                 # под этим именем пары после сида лежат в таблицах карты; в бою они идут через chrome

def cursor(q, cp):
    """курсор одним числом: −1 — не отправляется, None — конец строки"""
    return len(q) if cp is None else int(cp)
def parent_of(q, cp, v):
    """(текст, курсор) того же запроса без последнего набранного знака; None — значение не стоит прямо перед курсором"""
    c = len(q) if cp == -1 else cp
    if len(v) != 2 or c < 2 or c > len(q) or q[c - 2:c] != v: return None
    return q[:c - 1] + q[c:], (-1 if cp == -1 else c - 1)
def extra_text(q): return '&'.join(f'{k}={v}' for k, v in sorted((q.extra_params or {}).items()))

def requests_from_generators(repo, seed, links, live_gaps=None, pair_agent='chrome'):
    """→ список Request для RequestQueue: запросы связок карты; у пары есть parent — та же буква без второго знака. Уборка памяти на время сборки выключена: с ней вдвое дольше"""
    on = gc.isenabled(); gc.disable()
    try: return _build(repo, seed, links, live_gaps, pair_agent)
    finally:
        if on: gc.enable()
def _build(repo, seed, links, live_gaps, pair_agent):
    if repo not in sys.path: sys.path.insert(0, repo)
    want = {l.replace('|', '\t') for l in links}; F = [l.split('\t') for l in want]; blocks = {(f[0], f[2]) for f in F}; kinds = {f[3].split(':')[1] for f in F if f[0] == 'missed'}
    coarse = importlib.import_module('parser.links_en').coarse; s = seed.lower().strip(); names, mine, letters, out = {}, {}, {}, []
    def link_of(p, a, t, raw, tag):
        k = (p, a, t, raw, tag)
        if k not in names: names[k] = PAIR_LINK if t == 'X_BG' else coarse('\t'.join(k + ('',)))
        return names[k]
    def make(p, a, q, raw, tag): return Request(p, a, q.suffix_type, link_of(p, a, q.suffix_type, raw, tag), raw, q.suffix_val.lower(), q.query.lower(), cursor(q.query, q.cp_override), extra=extra_text(q), source=q)
    for p, (gen, cls) in CLASSES.items():
        if p == 'infix' and len(s.split()) < 2: continue                          # одно слово — вставлять некуда
        M = importlib.import_module(f'parser.{p}_parser_en'); Q = getattr(M, cls); G = getattr(importlib.import_module(f'parser.{p}_generator_en'), gen)('en')
        if p == 'missed':                                                         # из десятков поломок слова карте нужна часть: остальные варианты не строим (файл генератора не меняется)
            full = G.broken_variants
            def only(x, full=full): v = full(x); v.variants = [z for z in v.variants if z[1] in kinds]; return v
            G.broken_variants = only
            if not only(seed).variants: continue
        qs = [q for q in (G.generate(seed, live_gaps=live_gaps) if p == 'infix' else G.generate(seed))[1] if q.priority > 0 and not q.client_override]
        if p == 'infix': qs = list(G.probe_queries(seed)) + qs                    # проба мест: если она уже ушла до очереди — вернуть её ответы через q.already_sent
        todo = [(q, AGENTS if q.suffix_type == 'IPROBE' else tuple(q.agents or AGENTS[:2]) + ('safari',)) for q in qs if (p, q.suffix_type) in blocks or len(q.suffix_val) == 1]
        if p == 'suffix':                                                         # простой перебор «сид + знак» и пары после сида достраивает сам парсер, генератор их не даёт
            have = {(a, q.query) for q in qs if q.cp_override == -1 and not q.extra_params for a in tuple(q.agents or AGENTS[:2]) + ('safari',)}
            sweep = lambda c, a: Q(query=f'{s} {c}', suffix_val=c, suffix_label=f'simple_{c}' + ('_chr' if a == 'chrome' else ''), suffix_type='E_simple_chr' if a == 'chrome' else 'E_simple', priority=1, markers=[], cp_override=-1)
            todo += [(sweep(c, a), (a,)) for a in AGENTS for c in ABC + ('' if a == 'firefox' else DIGITS) if (a, f'{s} {c}') not in have]
            todo += [(Q(query=f'{s} {x}{y}', suffix_val=x + y, suffix_label=f'bg_{x}{y}', suffix_type='X_BG', priority=1, markers=['experiment', 'bigram'], cp_override=-1 if pair_agent == 'firefox' else len(s) + 3, variant='bigram', agents=(pair_agent,)), (pair_agent,)) for x in ABC for y in ABC]
        for q, agents in todo:
            tag = M._q_cp_tag(q) if p in ('infix', 'missed') else M._cp_tag(q.query, q.cp_override, s); raw = M._structure_keys(q, tag)[1]
            for a in agents:
                if link_of(p, a, q.suffix_type, raw, tag) in want: r = make(p, a, q, raw, tag); mine.setdefault(r.key, r); out.append(r)
                if len(q.suffix_val) == 1 and not q.extra_params: letters.setdefault((a, q.query.lower(), cursor(q.query, q.cp_override), ''), (p, a, q, raw, tag))
    for r in out:                                                                 # буква пары: сначала среди запросов карты, потом среди остальных; курсор в конце строки и «без курсора» — одно и то же
        par = parent_of(r.text, r.cursor, r.value)
        if par is None: continue
        t, c = par; keys = [(r.agent, t, x, '') for x in (c, *((len(t),) if c == -1 else (-1,) if c == len(t) else ()))]
        r.parent = next((mine[k] for k in keys if k in mine), None) or next((make(*letters[k]) for k in keys if k in letters), None) or Request(r.parser, r.agent, r.block, r.link, r.raw, r.value[0], t, c, source=dataclasses.replace(r.source, query=t, suffix_val=r.value[0], cp_override=c, suffix_label=str(r.source.suffix_label) + '_parent'))
    return out

def probe_requests(repo, seed):
    """проба мест инфикса, как сейчас: на каждое место пустая вставка, «a» и «s» — тремя агентами (9 запросов). Живое ли место, решает код парсера: infix_parser_en.py, этап «0. Проба», функция _insertion_between"""
    if repo not in sys.path: sys.path.insert(0, repo)
    if len(seed.split()) < 2: return []
    G = importlib.import_module('parser.infix_generator_en').InfixGeneratorEN('en')
    return [Request('infix', a, 'IPROBE', '', '', q.suffix_val.lower(), q.query.lower(), cursor(q.query, q.cp_override), source=q) for a in AGENTS for q in G.probe_queries(seed)]

def drop_dead_gaps(requests, live_gaps):
    """список можно собрать заранее, пока идёт проба мест (live_gaps=None), а потом выкинуть запросы мёртвых мест: выходит тот же список с точностью до 15 запросов"""
    return [r for r in requests if r.parser != 'infix' or r.block.startswith('IBRK_') or r.source.gap_index in live_gaps]

# ---------- сверка с трассами ----------
def seed_text(sd):
    """как сид был написан в прогоне (в списке сидов пакета дефис потерян: «epson et 2850» — это «epson et-2850»)"""
    n = len(sd.seed); return next(r.q[:n] for r in sd.rows if r.p == 'suffix' and r.q[:n].replace('-', ' ') == sd.seed)
def live_gaps_of(repo, sd):
    """какие места инфикса проба оставила живыми в том прогоне: по ним есть перебор букв"""
    if repo not in sys.path: sys.path.insert(0, repo)
    G = importlib.import_module('parser.infix_generator_en').InfixGeneratorEN('en'); T = [r.q for r in sd.rows if r.p == 'infix' and r.blk == 'IE']
    return {g.index for g in G.analyze_seed(seed_text(sd)).gaps if any(t.startswith(g.left + ' ') and t.endswith(' ' + g.right) for t in T)}
def requests_for_replay(repo, sd, links, answers):
    """запросы генераторов, на которые в трассах есть ответ (пары после сида — как в трассах, через firefox) → (запросы, пометка)"""
    R = requests_from_generators(repo, seed_text(sd), links, live_gaps_of(repo, sd), 'firefox'); ok = [r for r in R if r.key in answers]
    for r in ok:
        if r.parent is not None and r.parent.key not in answers: r.parent = None
    return ok, f'| построено {len(R)}, с ответом в трассах {len(ok)}'

if __name__ == '__main__':
    import csv, os
    repo, pack = sys.argv[1:3]; sys.path.insert(0, os.path.join(pack, 'engine')); from rows import SEEDS, data
    links = [r['link'] for r in csv.DictReader(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'map_links_en.csv'), encoding='utf-8-sig')) if r['role'] == 'map']; L = {l.replace('|', '\t') for l in links}; tot = [0, 0]
    for s in SEEDS:
        sd = data(s); have = {(r.st, r.rs, r.v, r.q, r.cp) for r in sd.rows if r.st in L and r.role <= 1}; R = requests_from_generators(repo, seed_text(sd), links, live_gaps_of(repo, sd), 'firefox'); made = {(r.link, r.raw, r.value, r.text, r.cursor) for r in R}
        tot[0] += len(have); tot[1] += len(have & made); print(f'{s[:41]:41} в трассах {len(have):6}, из них строят генераторы {len(have & made):6}, сверх трасс {len(made - have):4}', flush=True)
    print(f'всего {tot[1]} из {tot[0]}')
