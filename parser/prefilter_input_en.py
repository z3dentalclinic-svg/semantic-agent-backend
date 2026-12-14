"""
prefilter_input_en.py — вход английского пре-фильтра (filters/pre_filter_en.py) из файлов ключей парсеров.

Что делает:
  • сводит файлы ключей прогонов (keywords.jsonl.gz суффикса, префикса, инфикса, упущенных) в одну запись на ключ;
  • восстанавливает текст наших запросов: сервер пишет в файл ключей только лейбл и курсор источника, а правилам
    нужен сам запрос. Запрос берётся из тех же генераторов по лейблу (проверено на iphone repair: 8,19 млн
    источников из 5 прогонов восстановлены все);
  • собирает слова наших поломок сида и карту «слово поломки → слово сида».
Генераторы только читаются. Модуль пре-фильтра (filters/pre_filter_en.py) от парсеров не зависит — связь здесь.
"""
import gzip
import json
import re
import sys
from typing import Dict, List, Optional, Set, Tuple

INPUT_EN_BUILD = "pre_in_en_0.1"


def _generators(repo: Optional[str] = None):
    if repo and repo not in sys.path:
        sys.path.insert(0, repo)
    from parser.suffix_generator_en import SuffixGeneratorEN
    from parser.prefix_generator_en import PrefixGeneratorEN
    from parser.infix_generator_en import InfixGeneratorEN
    from parser.missed_generator_en import MissedGeneratorEN
    return {'suffix': SuffixGeneratorEN, 'prefix': PrefixGeneratorEN, 'infix': InfixGeneratorEN, 'missed': MissedGeneratorEN}


def breakage_info(seed: str, repo: Optional[str] = None) -> Tuple[Set[str], Dict[str, Set[str]]]:
    """→ (слова сломанных вариантов сида, карта «слово поломки → слова сида, которые оно заменяет»)."""
    G = _generators(repo)
    g = G['missed']()
    words = ' '.join(seed.lower().split()).split()
    toks: Set[str] = set()
    bmap: Dict[str, Set[str]] = {}
    variants = [v for _g, _k, _t, v in g.broken_variants(seed).variants]
    variants += [v for _k, _t, v in g.sfx._morph_seed_variants(words)]
    for v in variants:
        vt = v.split()
        toks.update(vt)
        missing = [w for w in words if w not in vt]
        for t in vt:
            if t not in words:
                bmap.setdefault(t, set()).update(missing or words)
    return toks, bmap


def label_maps(seed: str, repo: Optional[str] = None) -> Dict[str, dict]:
    """Для каждого парсера: лейбл источника → текст запроса."""
    G = _generators(repo)
    seed_l = ' '.join(seed.lower().split())
    M: Dict[str, dict] = {}
    for name, cls in G.items():
        g = cls()
        if name == 'infix':
            _a, qs = g.generate(seed_l, include_trigrams=True, include_bigram_conn=True)
        else:
            _a, qs = g.generate(seed_l)
        m = {q.suffix_label: q.query for q in qs}
        if name == 'infix':
            for q in g.probe_queries(seed_l):
                m.setdefault(q.suffix_label, q.query)
            # блок поломок карты инфикса 0.6 (пробный прогон iphone repair): лейбл "brk|{тег}|{место}", запрос — сам сломанный сид
            from parser.infix_generator_en import word_breakages, model_breakages, _breakable, BOUNDARY_KINDS_EN
            words = seed_l.split()
            var: Dict[str, str] = {}
            for idx, w in enumerate(words):
                br = word_breakages(w) if _breakable(w) else (model_breakages(w) if re.search(r'\d', w) else [])
                for _g, kind, nw, _off in br:
                    ws = list(words)
                    ws[idx] = nw
                    var.setdefault(f'{kind}_w{idx + 1}', ' '.join(ws))
            for k in range(1, len(words)):
                for kind, sep in BOUNDARY_KINDS_EN:
                    var.setdefault(f'{kind}_b{k}', ' '.join(words[:k]) + sep + ' '.join(words[k:]))
            m['__brk__'] = var
        for fn in ('human_session_queries', 'mobile_block_queries'):
            if hasattr(g, fn):
                try:
                    for item in getattr(g, fn)(seed_l):
                        m.setdefault(item[2], item[0])
                except Exception:
                    pass
        M[name] = m
    return M


def load_records(seed: str, runs: List[Tuple[str, str, str]], repo: Optional[str] = None):
    """runs: [(имя прогона, парсер, путь к keywords.jsonl.gz)] в порядке источников.
    → (записи для PreFilterEN, сводка)."""
    M = label_maps(seed, repo)
    seed_l = ' '.join(seed.lower().split())
    R: Dict[str, dict] = {}
    n_src = n_lost = 0
    lost: Dict[str, int] = {}
    for run_name, parser, path in runs:
        m = M[parser]
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                o = json.loads(line)
                k = ' '.join(o['keyword'].lower().split())
                x = R.get(k)
                if x is None:
                    x = R[k] = {'runs': set(), 'parsers': set(), 'types': set(), 'subtypes': set(), 'queries': [], '_seen': set()}
                x['runs'].add(run_name)
                x['parsers'].add(parser)
                x['types'].update(o.get('google_types') or [])
                x['subtypes'].update(o.get('google_subtypes') or [])
                for s in o['sources']:
                    lab = s['suffix_label']
                    q = m.get(lab)
                    if q is None:
                        if s['suffix_type'] == 'X_BG':
                            q = f"{seed_l} {s['suffix_val']}"
                        elif lab.startswith('brk|') and '__brk__' in m:
                            p = lab.split('|')
                            v = m['__brk__'].get(p[1])
                            if v is not None:
                                q = v + (' ' if p[2] == 'end_sp' else '')
                    if q is None:
                        n_lost += 1
                        lost[s['suffix_type']] = lost.get(s['suffix_type'], 0) + 1
                        continue
                    n_src += 1
                    key = (q, s['cp'])
                    if key not in x['_seen']:
                        x['_seen'].add(key)
                        x['queries'].append(key)
    for x in R.values():
        del x['_seen']
    return R, {'keys': len(R), 'sources': n_src, 'sources_without_query': n_lost, 'lost_by_type': lost,
               'runs': [r[0] for r in runs], 'build': INPUT_EN_BUILD}
