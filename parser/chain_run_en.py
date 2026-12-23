"""
chain_run_en.py — сквозной запуск английской цепочки по одному сиду на готовых прогонах парсеров:
    пре-фильтр → L0 → L1.5 → L2 → L2.5 (справка о сиде, судья Luna) → L3 (сильная модель на спорных) → контроль (голосование)
    → сверка групп (темы целиком) → двойники (одни и те же слова — одна корзина).

Ничего не парсит и не трогает работающий сервис: читает файлы ключей прогонов (keywords.jsonl.gz) и пишет в свою
закрытую папку. Задание — файл JSON (по умолчанию ops/chain_en_job.json), сиды и их прогоны — ops/chain_en_seeds.json.

Что сделано ради повторных запусков:
  • итог пре-фильтра (самая долгая часть) сохраняется на сид; следующий запуск берёт его готовым, пока не изменились
    файл пре-фильтра, генераторы запросов или сами прогоны;
  • векторы слов для L1.5 тоже сохраняются;
  • справка о сиде пишется один раз и лежит в файле; чтобы получить новую, в задании ставится "new_card": true;
  • ответы платных моделей хранятся по ключам: повторно оплачиваются только ключи, которых ещё не спрашивали при той
    же модели, инструкции, справке и строке уточнений.

Отложенные ключи: места и хвосты, которые подставил Google (правила R16 и R17 пре-фильтра), в цепочку не идут и пишутся
в glue.jsonl.gz.

На экран — только числа, отпечатки, буквы решений, оценки и текст справки (ключи не печатаются). Строки #… идут в порядке
сортировки ключей (все ключи после пре-фильтра вместе с отложенными), расшифровать их можно, только имея тот же список.
"""
import argparse
import array
import collections
import dataclasses
import gc
import glob
import gzip
import hashlib
import inspect
import json
import os
import pickle
import re
import resource
import sys
import time

_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and _extra not in sys.path:
    sys.path.append(_extra)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from parser import l0_run_en as R0                                                      # noqa: E402
from parser import l2_run_en as R2                                                      # noqa: E402
from parser.merge_en import canon                                                       # noqa: E402
from parser.prefilter_input_en import breakage_info, load_records                       # noqa: E402
from parser.prefilter_run_en import RUNS_ENV, run_file                                   # noqa: E402

_l15, _l2 = R2._l15, R2._l2
_l25 = R0._load('l2_5_filter_en', os.path.join('filters', 'l2_5_filter_en.py'))
_l3 = R0._load('l3_filter_en', os.path.join('filters', 'l3_filter_en.py'))
_tails = R0._load('seed_tails_en', os.path.join('filters', 'seed_tails_en.py'))
_ctl = R0._load('l3_control_en', os.path.join('filters', 'l3_control_en.py'))
_grp = R0._load('group_check_en', os.path.join('filters', 'group_check_en.py'))
_res = R0._load('rescue_names_en', os.path.join('filters', 'rescue_names_en.py'))
_tw = R0._load('twins_en', os.path.join('filters', 'twins_en.py'))

# CHAIN_RUN_EN_BUILD = "chain_run_en_0.1"
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.2"    # вторая часть справки — слова из сбора (filters/seed_tails_en.py), задание "tails": true
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.3"    # «how much» в замены уточнения о цене (L3); справка и уточнения итога — в meta.json
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.4"    # платный слой "control" — голосование моделей (filters/l3_control_en.py); строка #F — итог по ключам
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.5"    # платный слой "groups" — сверка групп (filters/group_check_en.py): темы с ответом 0 — в спорные
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.6"    # "rescue": true — возврат ключей с другим названием предмета или действия (filters/rescue_names_en.py)
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.7"    # "twins": true — ключи из одних и тех же слов в одну корзину (filters/twins_en.py), бесплатно
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.8"    # полные наборы прогонов (23.12, 08:20): "new_rescue" дополняет прежний список других названий, а не заменяет его
# CHAIN_RUN_EN_BUILD = "chain_run_en_0.9"    # двойные ключи (пометка L0 0.7) передаются в L2.5 0.10
CHAIN_RUN_EN_BUILD = "chain_run_en_0.10"     # "extra": "planner" — ключи планировщика Google проходят те же слои; к моделям идут только они

# оценка цены до запуска, $ за 1 000 ключей (замеры 21–22.12.2026)
RATE_L25 = {"gpt-6-luna": 0.03}
# RATE_L3 = {"gemini-4-hydrogen": 0.40, "gpt-6.1-terra": 0.45, "gpt-6-luna": 0.05, "gpt-6.2-sol": 0.9, "gemini-4-neon": 1.2}   (до 0.4)
RATE_L3 = {"gemini-4-hydrogen": 0.40, "gpt-6.1-terra": 0.13, "gpt-6-luna": 0.05, "gpt-6.2-sol": 0.9, "gemini-4-neon": 1.2, "gpt-6.3-astra": 0.6}


def slug_of(seed: str) -> str:
    return ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


def sha(*parts) -> str:
    h = hashlib.sha256()
    for p in parts:
        h.update(p if isinstance(p, bytes) else str(p).encode('utf-8'))
        h.update(b'\x00')
    return h.hexdigest()


def file_sha(*rel) -> str:
    return sha(*[open(os.path.join(ROOT, r), 'rb').read() for r in rel])


def rss() -> int:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)


# ── пре-фильтр с сохранением ─────────────────────────────────────────────────────────────────────────────────────
PRE_FILES = ('filters/pre_filter_en.py', 'parser/prefilter_input_en.py', 'parser/suffix_generator_en.py', 'parser/prefix_generator_en.py',
             'parser/infix_generator_en.py', 'parser/missed_generator_en.py')


def prefiltered(seed: str, runs, cache_dir: str, force: bool = False) -> dict:
    sizes = [(name, parser, os.path.getsize(path)) for name, parser, path in runs]
    sig = sha(seed, json.dumps(sizes), file_sha(*PRE_FILES), inspect.getsource(R0.lone_letter_share), inspect.getsource(R0.evidence_from_prefilter))[:16]
    path = os.path.join(cache_dir, f"pre-{slug_of(seed)}-{sig}.pkl.gz")
    if os.path.isfile(path) and not force:
        with gzip.open(path, 'rb') as f:
            d = pickle.load(f)
        d['from_cache'] = True
        return d
    records, _info = load_records(seed, runs)
    toks, bmap = breakage_info(seed)
    F = R0.PreFilterEN(seed, toks, mode='v1', breakage_map=bmap)
    R = F.run(records)
    glue = {k: x for k, x in R.items() if x['action'] in R0._pf.GLUE_ACTIONS and x.get('glue_band') != 'синтетика'}
    ev = R0.evidence_from_prefilter(R, seed)
    glue_ev = R0.evidence_from_prefilter({k: dict(x, action='', band=x['glue_band']) for k, x in glue.items()}, seed)   # для сверки (keep_glue)
    # 0.8: настоящие запросы (по меткам Google), которые сняли правила первой чистки, — для проверки глазами; в цепочку не идут
    cut = [(k, x['rule'], x['action'], x.get('twin') or '', x['mech'], sorted(x['subtypes']), len(x['queries']), (x['queries'] or [('', None)])[0][0], x['band'])
           for k, x in R.items() if (x['action'] in ('брак', 'дубль') and x['rule'] != 'R10' or x['action'] == '' and x['band'] == 'синтетика')
           and (x['mech'] in ('A', 'A2') or 'QUERY' in x['types'])]
    for part in (ev, glue_ev):                              # что сказал Google о ключе — для разбора ошибок
        for k in part:
            part[k]['types'], part[k]['subtypes'] = sorted(R[k]['types']), sorted(R[k]['subtypes'])
    qid, order, qlog = {}, [], {}
    for k, x in records.items():                            # журнал запросов — номерами, чтобы файл был компактным
        a = array.array('I')
        for q, _cp in x.get('queries') or []:
            i = qid.get(q)
            if i is None:
                i = qid[q] = len(order)
                order.append(q)
            a.append(i)
        qlog[k] = a
    d = {'build': R0.PREFILTER_EN_BUILD, 'ev': ev, 'forms': {k: set(v) for k, v in F.FORMS.items()}, 'records': len(records),
         'glue': {k: {'why': x['action'], 'rule': x['rule'], 'band': x['glue_band'], 'f': x.get('f'), 'types': sorted(x['types']), 'subtypes': sorted(x['subtypes'])} for k, x in glue.items()},
         'glue_ev': glue_ev, 'qlog': (order, qlog), 'rules': dict(F.stats.get('rules') or {}), 'cut': cut}
    os.makedirs(cache_dir, exist_ok=True)
    tmp = path + '.tmp'
    with gzip.open(tmp, 'wb', compresslevel=4) as f:
        pickle.dump(d, f, protocol=4)
    os.replace(tmp, path)
    d['from_cache'] = False
    return d


class CachedSim(_l15.MiniLMSimilarity):
    """Близость по MiniLM с сохранением векторов: модель загружается, только если нужен вектор, которого ещё нет."""

    def __init__(self, path: str):
        super().__init__()
        self.path, self.added = path, 0
        if os.path.isfile(path):
            with open(path, 'rb') as f:
                self._vec = pickle.load(f)

    def available(self) -> bool:
        return bool(self._vec) or self._get_model() is not None

    def warm(self, texts, batch: int = 64) -> int:
        n = 0
        if any(t not in self._vec for t in texts):
            n = super().warm(list(texts), batch)
            if n == 0:
                raise SystemExit('модель векторов недоступна, а готовых векторов не хватает — останов')
            self.added += n
        return n

    def save(self) -> None:
        if self.added:
            tmp = self.path + '.tmp'
            with open(tmp, 'wb') as f:
                pickle.dump(self._vec, f, protocol=4)
            os.replace(tmp, self.path)


# ── ответы платных моделей по ключам ─────────────────────────────────────────────────────────────────────────────
class PaidStore:
    def __init__(self, path: str):
        self.path, self.d = path, {}
        if os.path.isfile(path):
            with open(path, encoding='utf-8') as f:
                for line in f:
                    try:
                        o = json.loads(line)
                        self.d[(o['ctx'], o['k'])] = o['v']
                    except Exception:  # noqa: BLE001 — оборванная последняя строка
                        continue

    def get(self, ctx, k):
        return self.d.get((ctx, k))

    def put(self, ctx, pairs) -> None:
        with open(self.path, 'a', encoding='utf-8') as f:
            for k, v in pairs:
                if v is not None:
                    self.d[(ctx, k)] = v
                    f.write(json.dumps({'ctx': ctx, 'k': k, 'v': v}, ensure_ascii=False) + '\n')


class Budget:
    def __init__(self, cap: float):
        self.cap, self.spent, self.by = cap, 0.0, collections.Counter()

    def check(self, est: float, what: str) -> None:
        if self.spent + est > self.cap:
            raise SystemExit(f"останов: {what} — оценка ${est:.3f}, уже ${self.spent:.3f}, потолок ${self.cap:.2f}")

    def add(self, cost: float, provider: str) -> None:
        self.spent += cost
        self.by[provider] += cost


def with_store(orig, store: PaidStore, ctx: str, budget: Budget, rate: float, provider: str, name: str):
    """Обёртка judge_keys: ключи с готовым ответом берутся из файла, остальные — у модели."""
    def judge(keys, seed, *a, **kw):
        have = [store.get(ctx, k) for k in keys]
        need = [k for k, v in zip(keys, have) if v is None]
        st = {'cost_usd': 0.0, 'errors': [], 'failed_batches': 0}
        if need:
            budget.check(len(need) * rate / 1000.0, name)
            got, st = orig(need, seed, *a, **kw)
            budget.add(st.get('cost_usd') or 0.0, provider)
            store.put(ctx, zip(need, got))
            it = iter(got)
            have = [next(it) if v is None else v for v in have]
        st['asked'], st['reused'] = len(need), len(keys) - len(need)
        return have, st
    return judge


def planner_extra(seed: str, slug: str, base: str, ev: dict) -> dict:
    """Ключи планировщика (файл parser/planner_en.py), которых в сырье парсера нет даже в другом написании: {ключ: сведения для L0–L2.5}.
    Это готовые запросы Google, следов нашего перебора в них нет — первая чистка им не нужна, оценка парсинга — как у живого ключа."""
    path = os.path.join(base, 'planner', slug + '.json.gz')
    d = json.load(gzip.open(path, 'rt', encoding='utf-8'))
    have, out = {canon(k) for k in ev}, {}
    for name, rows in (d.get('ideas') or {}).items():
        for k, _v in rows:
            k = ' '.join(str(k).lower().split())
            c = canon(k)
            if c and c not in have:
                have.add(c)
                out[k] = {'band': 'живой', 'f': 0.95, 'mech': 'G', 'parsers': 0, 'sources': 0, 'note': 'планировщик Google', 'lone': 0.0, 'types': [], 'subtypes': []}
    return out


def google_instead(seed: str, forms, geo, quals, without: dict, accepted, grey, ql, sim) -> dict:
    """Что сам Google ставит на место уточнения (данные парсинга, как в L1.5 0.9): {уточнение: [(слова, доля запросов)]}."""
    l0 = R0.L0FilterEN(seed, forms=forms, geo=geo, qualifiers=R0.parser_qualifiers())
    f = _l15.L15FilterEN(l0, sim, seed_qualifiers=quals)
    phr, name = {}, {}
    for q in f.card_quals:
        for t, _n in without.get(q['q']) or []:
            ph = _l15.cond_norm(_l15._RX_ALNUM.findall(t))
            if ph and ph != ('no',):
                phr.setdefault(q['phrase'], set()).add(ph)
                name.setdefault((q['phrase'], ph), t)
    if not phr:
        return {}
    evd = f.condition_evidence(phr, accepted, grey, ql)
    out = {}
    for q in f.card_quals:
        rows = [(name[(qp, ph)], e['share']) for (qp, ph), e in evd.items()
                if qp == q['phrase'] and e['share'] >= _tails.GOOGLE_MIN_SHARE and e['queries'] >= 20 and not e['addition']]
        rows.sort(key=lambda x: -x[1])
        if rows:
            out[q['q']] = rows[:12]
    return out


def tails_card(seed: str, slug: str, accepted, grey, forms, geo, card: dict, job: dict, base: str, budget: Budget, ql=None, sim=None) -> dict:
    """Слова из сбора, разложенные сильной моделью. Пишется один раз на сид; новая — по "new_tails": true."""
    path = os.path.join(base, 'cards', f"{slug}-tails.json")
    if os.path.isfile(path) and not job.get('new_tails'):
        return json.load(open(path, encoding='utf-8'))
    from wordfreq import zipf_frequency as zf
    fw = R0._l0.FUNCTION_WORDS
    sf = {t for w in seed.lower().split() for t in _tails._tok(w)} | {t for v in forms.values() for f in v for t in _tails._tok(f)}
    names = getattr(geo, 'names', None) or {}
    # места в список не идут, кроме сида с местом: там они могут быть другим названием или частью места (northern ireland при uk)
    seed_has_place = 'geo' in list(R0.L0FilterEN(seed, forms=forms, geo=geo, qualifiers=R0.parser_qualifiers()).ROLE_AT)
    is_place = None if seed_has_place else (lambda t: t in names and (' ' in t or zf(t, 'en') < 4.0))
    quals = list(card.get('qualifiers') or [])
    alive = list(accepted) + list(grey)
    neg = R0._l0.NEGATIONS
    terms = _tails.tail_terms(alive, sf, fw, is_place, negations=neg)
    known = {t for t, _n in terms}
    without = {}
    for q in quals:
        kk = [k for k in alive if _l25.missing_qualifier(k, [q])]
        tw = _tails.tail_terms(kk, sf, fw, is_place, max_terms=120, negations=neg)
        without[q] = tw
        terms += [(t, n) for t, n in tw if t not in known]
        known |= {t for t, _n in tw}
    google = {}
    if quals and ql is not None:
        big = lambda w: (names.get(w) or 0) >= 50000              # сочетание с городом («card dublin») — не замена условия
        plain = {q: [(t, n) for t, n in tw if t not in names and not any(big(w) for w in t.split())] for q, tw in without.items()}
        google = google_instead(seed, forms, geo, quals, plain, accepted, grey, ql, sim)
        print(f"на место уточнения Google ставит: {({q: [(hashlib.sha256(f'tail|{seed}|{t}'.encode()).hexdigest()[:12], round(sh, 2)) for t, sh in v] for q, v in google.items()})}")
    model = job.get('tails_model') or _l25.CARD_MODEL
    effort = job.get('tails_effort') or 'low'
    budget.check(0.12, 'слова из сбора')
    d = _tails.make_tail_card(seed, terms, _l3.card_lines(card), quals, _l25._call_openai,
                              _l25.CARD_PRICES_BY_MODEL.get(model, _l3.PRICES.get(model, (8.0, 40.0))), model, effort, terms_without=without, google=google)
    d['google'] = google
    budget.add(d.get('cost_usd') or 0.0, 'openai')
    if not d.get('ok'):
        raise SystemExit(f"слова из сбора не разложены: {d.get('error')}")
    if os.path.isfile(path):
        os.replace(path, path.replace('.json', time.strftime('-до-%Y%m%d-%H%M%S.json')))
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    return d


def seed_forms_of(seed: str, keys) -> set:
    """Слова сида и их формы, какие встретились в ключах (одна основа). Слова на -er (heater, runners, fitter) — не форма
    слова сида, а отдельное слово: оно само составляет группу."""
    own = set(_tails._tok(seed))
    st = {_l25._stem(t) for t in own}
    er = lambda t: re.search(r'(er|ers|or|ors)$', t) is not None
    return {t for k in keys for t in _tails._tok(k) if _l25._stem(t) in st and not er(t)} | own


def place_test(geo):
    """Название места (кроме частых английских слов) группой не считается: города проверяют L0–L2."""
    from wordfreq import zipf_frequency as zf
    names = getattr(geo, 'names', None) or {}
    return lambda t: t in names and (' ' in t or zf(t, 'en') < 4.0)


def rescue_layer(seed: str, slug: str, full: dict, why15: dict, forms, geo, card: dict, job: dict, base: str, budget: Budget):
    """Ключи L1.5 «нет предмета» / «нет действия», где предмет или действие названы другим словом. → ({ключ: слово}, ответ модели)."""
    ko = [k for k, c in full.items() if c == 'o']
    ka = [k for k, c in full.items() if c == 'a']
    name = lambda ks: next((m[1] for k in ks for m in [re.search(r'«([^»]+)»', why15.get(k) or '')] if m), '')
    obj, act = name(ko), name(ka)
    path = os.path.join(base, 'cards', f'{slug}-rescue.json')
    d = json.load(open(path, encoding='utf-8')) if os.path.isfile(path) and not job.get('new_rescue') else None
    if d and d.get('build') != _res.RESCUE_EN_BUILD:           # другая редакция вопроса — спросить заново
        d = None
    old = json.load(open(path, encoding='utf-8')) if d is None and os.path.isfile(path) else None      # 0.8: прежний список не теряется
    if old and old.get('build') != _res.RESCUE_EN_BUILD:
        old = None
    if d is None:
        sf = {t for w in seed.lower().split() for t in _tails._tok(w)} | {t for v in forms.values() for f in v for t in _tails._tok(f)}
        fw, neg, isp = R0._l0.FUNCTION_WORDS, R0._l0.NEGATIONS, place_test(geo)
        to = _res.lost_terms(ko, sf, fw, isp, neg) if len(ko) >= _res.MIN_KEYS else []
        ta = _res.lost_terms(ka, sf, fw, isp, neg) if len(ka) >= _res.MIN_KEYS else []
        model, effort = _l25.CARD_MODEL, 'low'
        budget.check(0.08, 'другие названия предмета и действия')
        d = _res.make_names(seed, _l3.card_lines(card), obj, act, to, ta, _l25._call_openai, _l3.PRICES[model], model, effort)
        budget.add(d.get('cost_usd') or 0.0, 'openai')
        if not d.get('ok'):
            raise SystemExit(f"другие названия не получены: {d.get('error')}")
        if old:                                               # 0.8: новые ключи добавляют названия, старые решения остаются в силе
            for part in ('object', 'action'):
                d[part] = list(dict.fromkeys(list(old.get(part) or []) + list(d.get(part) or [])))
            d['merged'] = True
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(d, f, ensure_ascii=False, indent=1)
    objf = {t for w in _tails._tok(obj) for t in {w} | set(forms.get(w) or [])}
    return _res.rescue(ko, ka, d, objf), d


def groups_layer(seed: str, slug: str, verdict: dict, card: dict, geo, job: dict, base: str, budget: Budget) -> dict:
    """Сверка групп с запасом ответов: те же группы и справка — второй раз не оплачиваются."""
    model, effort = job.get('groups_model') or _grp.MODEL, job.get('groups_effort') or _grp.EFFORT
    prices = _l3.PRICES[model]
    fw, neg, isp, sf = R0._l0.FUNCTION_WORDS, R0._l0.NEGATIONS, place_test(geo), seed_forms_of(seed, verdict)
    mk = int(job.get('groups_min_keys') or _grp.MIN_KEYS)
    G = _grp.groups_of(verdict, sf, fw, isp, neg, mk)
    ctx = _grp.groups_ctx(G, _l3.card_lines(card), model, effort)
    path = os.path.join(base, 'cards', f'{slug}-groups-{ctx}.json')
    if os.path.isfile(path):
        return dict(json.load(open(path, encoding='utf-8')), reused=True)
    known = {}                                                # 0.6: решения по темам с прошлых прогонов (та же справка, модель, инструкция)
    if not job.get('new_groups'):
        for f in sorted(glob.glob(os.path.join(base, 'cards', f'{slug}-groups-*.json')), key=os.path.getmtime):
            d = json.load(open(f, encoding='utf-8'))
            if d.get('model') == f'{model}:{effort}' and d.get('build') in ('groups_en_0.2', 'groups_en_0.3') and d.get('card') in (None, _l3.card_lines(card)):
                known.update({g['term']: g for g in d.get('groups') or [] if g.get('first') is not None})
    n_new = sum(1 for g in G if g['term'] not in known or not _grp.same_group(g, known[g['term']]))
    est = n_new * 0.0012 * prices[1] / 40                     # замер 23.12.2026: 412 групп — 42 цента, 98 — 10 центов
    budget.check(est, f'сверка групп, {n_new} новых групп')
    r = _grp.check_groups(verdict, seed, _l3.card_lines(card), sf, fw, _l25._call_openai, prices, isp, neg, model, effort, min_keys=mk, known=known)
    budget.add(r.get('cost_usd') or 0.0, 'openai')
    r.update({'seed': seed, 'ctx': ctx, 'model': f'{model}:{effort}', 'card': _l3.card_lines(card)})
    if r.get('ok') and not r.get('errors'):
        with open(path, 'w', encoding='utf-8') as f:
            json.dump(r, f, ensure_ascii=False, indent=1)
    return dict(r, reused=False)


def two(x, scale=99) -> str:
    return '..' if x is None else f"{max(0, min(99, int(round(float(x) * scale)))):02d}"


def out_lines(tag: str, slug: str, s: str, width: int = 240) -> None:
    for i in range(0, len(s), width):
        print(f"#{tag} {slug} {s[i:i + width]}")


def run_seed(seed: str, run_args, job: dict, base: str, budget: Budget) -> None:
    t0 = time.time()
    slug = slug_of(seed)
    runs = []
    for r in run_args:
        parser, _, value = r.partition('=')
        if parser not in RUNS_ENV or not value:
            raise SystemExit(f'{r}: нужен вид ПАРСЕР=ПРОГОН')
        runs.append((f'{parser}:{value}', parser, run_file(parser, value)))
    cache = os.path.join(base, 'chain-cache')
    for d in (cache, os.path.join(base, 'cards'), os.path.join(base, 'paid')):
        os.makedirs(d, exist_ok=True)
    pre = prefiltered(seed, runs, cache, force=bool(job.get('force_pre')))
    gc.collect()
    ev, glue = pre['ev'], pre['glue']
    if job.get('keep_glue'):                                # сверка с прежними итогами: отложенные ключи возвращаются в цепочку
        order0 = {k: i for i, k in enumerate(pre['qlog'][1])}
        ev = {k: v for k, v in sorted({**ev, **pre['glue_ev']}.items(), key=lambda x: order0.get(x[0], 0))}
        glue = {}
    extra = {}
    if job.get('extra') == 'planner':                       # 0.10: ключи планировщика — рядом с ключами парсера (L2 считает хвосты по всем вместе)
        extra = planner_extra(seed, slug, base, ev)
        glue = {k: v for k, v in glue.items() if k not in extra}
        ev = {**ev, **extra}
        print(f"ключей планировщика, которых нет у парсера: {len(extra)}", flush=True)
    keys = sorted(set(ev) | set(glue))
    t1 = time.time()
    print(f"== {slug}: после пре-фильтра {len(keys)}, из них отложено с подставленным местом {sum(1 for g in glue.values() if g.get('rule') == 'R16')}, с подставленным хвостом {sum(1 for g in glue.values() if g.get('rule') == 'R17')}; "
          f"{'готовый' if pre['from_cache'] else 'посчитан заново'} за {t1 - t0:.0f} с; память {rss()} МБ", flush=True)
    if job.get('stage') == 'pre':
        print(f"#K {slug} {len(keys)} {R2.salt_of(keys)[:16]}")
        return

    # справка о сиде
    card = None
    cpath = os.path.join(base, 'cards', slug + '.json')
    if os.path.isfile(cpath) and not job.get('new_card'):
        card = json.load(open(cpath, encoding='utf-8'))
    elif job.get('card', True):
        budget.check(0.02, 'справка о сиде')
        card = _l25.make_seed_card(seed)
        budget.add(card.get('cost_usd') or 0.0, 'openai')
        if not card.get('ok'):
            raise SystemExit(f"справка о сиде не получена: {card.get('error')}")
        if os.path.isfile(cpath):
            os.replace(cpath, cpath.replace('.json', time.strftime('-до-%Y%m%d-%H%M%S.json')))
        with open(cpath, 'w', encoding='utf-8') as f:
            json.dump(card, f, ensure_ascii=False, indent=1)
    if card:
        print(f"#C {slug} {card.get('model')} уточнения={card.get('qualifiers')} | " + ' | '.join(_l3.card_lines(card)))
    seed_quals = list((card or {}).get('qualifiers') or []) or None

    # L0 → L1.5 → L2
    quals = R0.parser_qualifiers()
    geo, _gi = R0.make_geo(job.get('geo') or 'mixed', list(ev))
    sim = CachedSim(os.path.join(cache, f"vec-{slug}.pkl"))
    order, qlog = pre['qlog']
    ql = (lambda: ((k, [order[i] for i in a]) for k, a in qlog.items())) if seed_quals else None
    code, part, rec = R2.chain(seed, ev, pre['forms'], quals, geo, sim=sim, seed_quals=seed_quals, query_log=ql)
    sim.save()
    t2 = time.time()
    repl = rec['replacements']
    full = {k: code.get(k, 'S') for k in keys}
    line = ''.join(full[k] for k in keys)
    n = collections.Counter('валид' if c in 'VU' else 'мусор' if c in R2.TRASH_CODES else 'отложено' if c == 'S' else 'спорные' for c in line)
    print(f"L0–L2 ({R0.L0_EN_BUILD}, {_l15.L15_EN_BUILD}, {_l2.L2_EN_BUILD}): {dict(n)}; {t2 - t1:.0f} с; векторов досчитано {sim.added}; "
          f"замен уточнения {({q: len(v) for q, v in repl.items()})}; память {rss()} МБ", flush=True)

    why15, l2rec, res0 = rec['why15'], rec['l2rec'], rec['res0']
    accepted = [k for k in keys if full[k] in 'VU']
    grey = [k for k in keys if full[k] not in 'VUS' and full[k] not in R2.TRASH_CODES]
    if card and job.get('tails'):                            # 0.2: слова из сбора дописываются в строки справки и в замены уточнений
        td = tails_card(seed, slug, accepted, grey, pre['forms'], geo, card, job, base, budget, ql, sim)
        lines2 = _tails.extend_lines(_l3.card_lines(card), td)
        card = dict(card, text=_l25.CARD_TITLE + '\n' + '\n'.join(lines2))
        repl = _tails.extend_replacements(repl, td, lambda a, b: _l25._stem(a) == _l25._stem(b))
        hh = lambda x: hashlib.sha256(f'tail|{seed}|{x}'.encode('utf-8')).hexdigest()[:12]
        print(f"слова из сбора ({td.get('build')}, {td.get('model')}): показано {td.get('terms')}, другие названия {len(td.get('names') or [])}, "
              f"вместо уточнений {({q: len(v) for q, v in (td.get('instead') or {}).items()})}, другое {len(td.get('other') or [])}, "
              f"отброшено {len(td.get('dropped') or [])}; ${td.get('cost_usd', 0):.4f}, {td.get('sec')} с")
        print(f"#W {slug} names " + ' '.join(hh(x) for x in td.get('names') or []))
        for q, v in (td.get('instead') or {}).items():
            print(f"#W {slug} instead:{q.replace(' ', '_')} " + ' '.join(hh(x) for x in v))
        if td.get('other'):
            print(f"#W {slug} other " + ' '.join(hh(x) for x in td.get('other') or []))
    for q in (card or {}).get('qualifiers') or []:            # 0.3: вопрос «how much …» — то же, что price / cost (L0 0.6, L2.5 0.9)
        if _l25.price_question(q) and _l25.PRICE_QUESTION not in repl.get(q, []):
            repl = {**repl, q: [_l25.PRICE_QUESTION] + list(repl.get(q, []))}
    j_letter, j_score, l3_ans = {}, {}, {}
    paid = set(job.get('paid') or [])
    back, back_d = {}, None
    if card and job.get('rescue'):                           # 0.6: «can you take nurofen…», «mobile puncture repair…» — из мусора в спорные
        back, back_d = rescue_layer(seed, slug, full, why15, pre['forms'], geo, card, job, base, budget)
        for k in back:
            full[k] = 'N'
        grey = [k for k in keys if full[k] not in 'VUS' and full[k] not in R2.TRASH_CODES]
        line = ''.join(full[k] for k in keys)
        hh = lambda x: hashlib.sha256(f'tail|{seed}|{x}'.encode('utf-8')).hexdigest()[:12]
        print(f"возврат ({back_d.get('build')}, {back_d.get('model')}): предмет «{back_d.get('obj')}» — названий {len(back_d.get('object') or [])}, действие «{back_d.get('act')}» — "
              f"{len(back_d.get('action') or [])}, отброшено {len(back_d.get('dropped') or [])}; из мусора в спорные {len(back)}; ${back_d.get('cost_usd', 0):.4f}; {back_d.get('error') or ''}", flush=True)
        print(f"#W {slug} lost_object " + ' '.join(hh(x) for x in back_d.get('object') or []))
        print(f"#W {slug} lost_action " + ' '.join(hh(x) for x in back_d.get('action') or []))
    if extra:                                                # 0.10: ключи парсера уже решены прошлым прогоном — модели видят только новые
        accepted, grey = [k for k in accepted if k in extra], [k for k in grey if k in extra]
        print(f"ключи планировщика после L0–L2: валид {len(accepted)}, спорные {len(grey)}, мусор {len(extra) - len(accepted) - len(grey)}", flush=True)
    result = {'keywords': list(accepted), 'keywords_grey': list(grey), 'anchors': [], 'seed_qualifier_replacements': repl}
    store = PaidStore(os.path.join(base, 'paid', slug + '.jsonl'))

    if 'l25' in paid and accepted:
        t = time.time()
        cfg = _l25.L2_5JudgeConfig(judge_prompt=job.get('l25_prompt') or _l25.JUDGE_PROMPT)
        text = card.get('text', '') if card and card.get('ok') else ''
        ctx = 'l25:' + sha(cfg.judge_model, cfg.judge_effort, _l25.JUDGE_PROMPTS[cfg.judge_prompt], _l25.JUDGE_TAIL_RU, text, cfg.region, cfg.language)[:12]
        orig = _l25.judge_keys
        _l25.judge_keys = with_store(orig, store, ctx, budget, RATE_L25.get(cfg.judge_model, 0.05), 'openai', 'L2.5')
        try:
            same = {k for k, c in rec['cond'].items() if c[0] == 'same'}
            # result = _l25.apply_l2_5_filter_en(result, seed, config=cfg, card=card, parse_scores={k: ev[k]['f'] for k in accepted}, condition_same=same)   (до 0.9)
            result = _l25.apply_l2_5_filter_en(result, seed, config=cfg, card=card, parse_scores={k: ev[k]['f'] for k in accepted}, condition_same=same, double_keys=rec['double'])
        finally:
            _l25.judge_keys = orig
        for tr in result['_l2_5_trace']:
            j_letter[tr['keyword']] = {'VALID': 'v', 'GREY': 'g', 'TRASH': 't'}[tr['label']] if tr['model_score'] is not None else 'n'
            j_score[tr['keyword']] = tr['model_score']
        st = result['l2_5_stats']
        print(f"L2.5 ({_l25.L25_EN_BUILD}, {cfg.judge_model}, {cfg.judge_prompt}, ctx {ctx}): валид {st['l2_5_valid']}, спорные {st['l2_5_grey']} (из них двойных вместо мусора {st['l2_5_double_saved']}), мусор {st['l2_5_trash']}, "
              f"без оценки {st['l2_5_no_score']}; спрошено {st.get('asked')}, готовых {st.get('reused')}; ${st['cost_usd']:.4f}; {time.time() - t:.0f} с; {st.get('errors') or ''}", flush=True)

    if 'l3' in paid and result['keywords_grey']:
        t = time.time()
        cfg3 = _l3.L3ConfigEN(model_spec=job.get('l3_model') or _l3.MODEL_SPEC, prompt=job.get('l3_prompt') or _l3.PROMPT)
        if job.get('l3_threads'):
            cfg3.threads = int(job['l3_threads'])
        ql3 = _l3.qualifier_line((card or {}).get('qualifiers') or [], repl)
        ctx = 'l3:' + sha(cfg3.model_spec, _l3.PROMPTS[cfg3.prompt], '\n'.join(_l3.card_lines(card)), ql3, cfg3.region, cfg3.language)[:12]
        model = cfg3.model_spec.partition(':')[0]
        orig3 = _l3.judge_keys
        _l3.judge_keys = with_store(orig3, store, ctx, budget, RATE_L3.get(model, 1.0), 'gemini' if model.startswith('gemini') else 'openai', 'L3')
        try:
            result = _l3.apply_l3_filter_en(result, seed, config=cfg3, card=card, replacements=repl)
        finally:
            _l3.judge_keys = orig3
        for tr in result['_l3_trace']:
            l3_ans[tr['keyword']] = tr['binary']
        st = result['l3_stats']
        print(f"L3 ({_l3.L3_EN_BUILD}, {cfg3.model_spec}, {cfg3.prompt}, ctx {ctx}): на входе {st.get('input_grey')}, оставлено {st.get('l3_valid')}, "
              f"удалено {st.get('l3_trash')}, без ответа {st.get('l3_error')}; спрошено {st.get('asked')}, готовых {st.get('reused')}; "
              f"${st.get('cost_usd', 0):.4f}; {time.time() - t:.0f} с; запасная модель {st.get('fallback_batches', 0)} пачек; {st.get('errors') or ''}", flush=True)

    again = {}
    if job.get('l3_again') and 'l3' in paid:                 # 0.9: проверка — двойные ключи спрашиваются у L3 заново, без запаса ответов
        part_d = [tr['keyword'] for tr in result.get('_l2_5_trace') or [] if tr.get('double_saved')]
        budget.check(len(part_d) * int(job['l3_again']) * RATE_L3.get(model, 1.0) / 1000.0, 'повтор L3')
        cost_a = 0.0
        for i in range(int(job['l3_again'])):                # в каждом повторе другой размер пачки — другое соседство ключей
            got, sa = _l3.judge_keys(part_d, seed, card, None, repl, dataclasses.replace(cfg3, batch_size=max(3, cfg3.batch_size // (i + 1))))
            cost_a += sa.get('cost_usd') or 0.0
            for k, v in zip(part_d, got):
                again.setdefault(k, []).append(v)
        budget.add(cost_a, 'gemini' if model.startswith('gemini') else 'openai')
        first_l3 = {k: l3_ans.get(k) for k in part_d}
        print(f"двойные ключи, которые без исключения ушли бы в мусор: {len(part_d)}; L3 оставил {sum(v == 1 for v in first_l3.values())}, удалил {sum(v == 0 for v in first_l3.values())}; "
              f"повторы: оставил {[sum(a[i] == 1 for a in again.values()) for i in range(int(job['l3_again']))]}, ответ каждый раз тот же у {sum(len({first_l3[k], *a}) == 1 for k, a in again.items())}; ${cost_a:.4f}", flush=True)

    ctl = {}
    if 'control' in paid:                                    # 0.4: голосование — второе мнение по всем ключам, арбитры на расхождениях
        t = time.time()
        qs = list((card or {}).get('qualifiers') or [])
        same = {k for k, c in rec['cond'].items() if c[0] == 'same'}
        first = _ctl.first_votes(result.get('_l2_5_trace'), result.get('_l3_trace'), _l25.YES_MIN, _l25.NO_MAX,
                                 missing=lambda k: bool(_l25.missing_qualifier(k, qs)) and k not in same)
        ql3 = _l3.qualifier_line(qs, repl)

        def ask(part, spec):
            c = _l3.L3ConfigEN(model_spec=spec, fallback_spec='', threads=int(job.get('control_threads') or 48))
            cx = 'l3:' + sha(spec, _l3.PROMPTS[c.prompt], '\n'.join(_l3.card_lines(card)), ql3, c.region, c.language)[:12]
            m = spec.partition(':')[0]
            return with_store(_l3.judge_keys, store, cx, budget, RATE_L3.get(m, 1.0), 'gemini' if m.startswith('gemini') else 'openai', 'контроль')(
                part, seed, card, None, repl, c)

        result = _ctl.apply_control_en(result, ask, first, _ctl.ControlConfigEN(**(job.get('control') or {})))
        ctl = {tr['keyword']: tr for tr in result['_control_trace']}
        st = result['control_stats']
        print(f"контроль ({st['build']}, {st['second']}): проверено {st['checked']}, разошлись {st['split']}, {st['moved']}; спрошено {st['asked']}; "
              f"${st['cost_usd']:.4f}; {time.time() - t:.0f} с; {st['errors'] or ''}", flush=True)

    topic, gr = {}, None
    if 'groups' in paid:                                     # 0.5: одинаковые запросы — одно решение; тема с ответом 0 идёт в спорные
        kept, grey_now = set(result['keywords']), set(result['keywords_grey'])
        verdict = {k: int(k in kept) for k in keys if (j_letter.get(k) or k in l3_ans) and k not in grey_now}
        gr = groups_layer(seed, slug, verdict, card, geo, job, base, budget)
        topic = {k: t for k, t in gr['cut'].items() if k in kept}
        result['keywords'] = [k for k in result['keywords'] if k not in topic]
        result['keywords_grey'] = list(result['keywords_grey']) + list(topic)
        n = collections.Counter(g['answer'] for g in gr['groups'])
        print(f"сверка групп ({gr['build']}, {gr.get('model')}): групп {len(gr['groups'])}, ответы {dict(n)}, в спорные {len(topic)} ключей; "
              f"{'готовая' if gr['reused'] else 'из запаса ' + str(gr.get('reused_groups', 0)) + ' тем'}; ${0.0 if gr['reused'] else gr.get('cost_usd', 0):.4f}; {gr.get('errors') or ''}", flush=True)
        for g in gr['groups']:
            h = hashlib.sha256(f"tail|{seed}|{g['term']}".encode('utf-8')).hexdigest()[:12]
            print(f"#Q {slug} {h} {g['n_keep']} {g['n_cut']} {g['first'] or '-'}{g['second'] or '.'}")

    twin = {}
    if job.get('twins'):                                     # 0.7: «iphone price repair» и «iphone repair price» — одно решение
        kept, grey_now = set(result['keywords']), set(result['keywords_grey'])
        judged = {k for k in keys if j_letter.get(k) or k in l3_ans}
        now = {k: 'S' if full[k] == 'S' else 'V' if k in kept else 'G' if k in grey_now else 'T' for k in keys}
        twin = {k: m for k, m in _tw.check_twins(now, judged).items() if not (m['to'] == 'V' and k in topic)}
        up, grey_in = {k for k, m in twin.items() if m['to'] == 'V'}, {k for k, m in twin.items() if m['to'] == 'G'}
        result['keywords'] = [k for k in result['keywords'] if k not in grey_in] + sorted(up)
        result['keywords_grey'] = [k for k in result['keywords_grey'] if k not in up] + sorted(grey_in)
        print(f"двойники ({_tw.TWINS_EN_BUILD}): {dict(collections.Counter(now[k] + '→' + m['to'] for k, m in twin.items()))}", flush=True)

    valid, left = set(result['keywords']), set(result['keywords_grey'])
    if extra:                                                # 0.10: итог — только по ключам планировщика; ключи уходят зашифрованной выгрузкой
        from parser.export_en import WIDTH, seal
        rows = [[k, 'V' if k in valid else 'G' if k in left else 'T', full[k], j_score.get(k), l3_ans.get(k), rec['double'].get(k),
                 ((f'возврат: {back[k]}' if k in back else why15.get(k)) or (l2rec[k]['decision'] if k in l2rec else res0[k]['reason']) or '')[:160]] for k in sorted(extra)]
        out = os.path.join(base, f"{job.get('tag') or 'planner'}-{slug}")
        os.makedirs(out, exist_ok=True)
        with gzip.open(os.path.join(out, 'result.jsonl.gz'), 'wt', encoding='utf-8', compresslevel=6) as f:
            for r in rows:
                f.write(json.dumps({'keyword': r[0], 'label': {'V': 'VALID', 'G': 'GREY', 'T': 'TRASH'}[r[1]], 'code': r[2], 'l25_score': r[3], 'l3': r[4], 'double': r[5], 'reason': r[6]}, ensure_ascii=False) + '\n')
        nf = collections.Counter(r[1] for r in rows)
        print(f"ИТОГ {slug}, ключи планировщика: валид {nf['V']}, спорных {nf['G']}, мусор {nf['T']}; всего {len(rows)}; {time.time() - t0:.0f} с; память {rss()} МБ")
        data = gzip.compress(json.dumps({'keys': rows, 'raw_union': 0, 'records': 0, 'seed': seed, 'card': _l3.card_lines(card)}, ensure_ascii=False).encode('utf-8'), 9)
        z = seal(data, os.path.join(ROOT, 'ops', 'export_pub.pem'))
        print(f"#EK {slug} {hashlib.sha256(data).hexdigest()} {len(data)} {z['key']}")
        for i in range(0, len(z['data']), WIDTH):
            print(f"#ED {slug} {z['data'][i:i + WIDTH]}")
        sys.stdout.flush()
        return
    final = {k: ('S' if full[k] == 'S' else 'V' if k in valid else 'G' if k in left else 'T') for k in keys}
    nf = collections.Counter(final.values())
    print(f"ИТОГ {slug}: валид {nf['V']}, осталось спорных {nf['G']}, мусор {nf['T']}, отложено {nf['S']}; всего {len(keys)}; {time.time() - t0:.0f} с; память {rss()} МБ")

    out = os.path.join(base, f"{job.get('tag') or 'chain'}-{slug}")
    os.makedirs(out, exist_ok=True)
    with gzip.open(os.path.join(out, 'result.jsonl.gz'), 'wt', encoding='utf-8', compresslevel=6) as f:
        for k in keys:
            if full[k] == 'S':
                continue
            e = ev[k]
            f.write(json.dumps({'keyword': k, 'label': {'V': 'VALID', 'G': 'GREY', 'T': 'TRASH'}[final[k]], 'code': full[k],
                                'reason': (f'возврат: другое название — {back[k]}' if k in back else why15.get(k)) or (l2rec[k]['decision'] if k in l2rec else res0[k]['reason']),
                                'l25': j_letter.get(k), 'l25_score': j_score.get(k), 'l3': l3_ans.get(k), 'votes': (ctl.get(k) or {}).get('votes'), 'topic': topic.get(k), 'twin': (twin.get(k) or {}).get('twin'),
                                'f': e['f'], 'band': e['band'], 'mech': e['mech'], 'double': rec['double'].get(k), 'l3_again': again.get(k),
                                'parsers': e['parsers'], 'types': e['types'], 'subtypes': e['subtypes']}, ensure_ascii=False) + '\n')
    with gzip.open(os.path.join(out, 'glue.jsonl.gz'), 'wt', encoding='utf-8', compresslevel=6) as f:
        for k in sorted(glue):
            f.write(json.dumps({'keyword': k, **glue[k]}, ensure_ascii=False) + '\n')

    with open(os.path.join(out, 'meta.json'), 'w', encoding='utf-8') as f:      # 0.3: с чем шли к моделям — для проверки вторым мнением
        json.dump({'seed': seed, 'builds': [R0.PREFILTER_EN_BUILD, R0.L0_EN_BUILD, _l15.L15_EN_BUILD, _l2.L2_EN_BUILD, _l25.L25_EN_BUILD, _l3.L3_EN_BUILD, _ctl.CONTROL_EN_BUILD, _grp.GROUPS_EN_BUILD, _res.RESCUE_EN_BUILD, _tw.TWINS_EN_BUILD, CHAIN_RUN_EN_BUILD],
                   'card_lines': _l3.card_lines(card), 'qualifiers': list((card or {}).get('qualifiers') or []), 'replacements': repl,
                   'job': job, 'groups': (gr or {}).get('groups')}, f, ensure_ascii=False, indent=1)

    if job.get('codes', True):
        print(f"#K {slug} {len(keys)} {R2.salt_of(keys)[:16]}")
        out_lines('L', slug, line)
        if j_letter:
            out_lines('J', slug, ''.join(j_letter.get(k, '.') for k in keys))
            out_lines('P', slug, ''.join(two(j_score.get(k), 0.99) for k in keys))
        if l3_ans:
            out_lines('3', slug, ''.join('.' if k not in l3_ans else '?' if l3_ans[k] is None else str(l3_ans[k]) for k in keys))
        if ctl:                                              # 0.4: ответы контроля и итог по ключам
            for tg, sp in (('T', _ctl.SECOND_SPEC),) + tuple(zip('HA', _ctl.ARBITERS)):
                out_lines(tg, slug, ''.join('.' if k not in ctl or ctl[k]['votes'].get(sp) is None else str(ctl[k]['votes'][sp]) for k in keys))
        out_lines('F', slug, ''.join(final[k] for k in keys))
        if job.get('scores'):
            out_lines('f', slug, ''.join(two(ev[k]['f'] if k in ev else None) for k in keys))
            out_lines('M', slug, ''.join('.' if k not in ev else {'A2': 'a'}.get(ev[k]['mech'], ev[k]['mech'] or '?') for k in keys))
            out_lines('N', slug, ''.join('.' if k not in ev else str(min(9, ev[k]['parsers'])) for k in keys))
        for q, v in repl.items():                            # подтверждённые замены уточнения — отпечатками
            print(f"#R {slug} {q.replace(' ', '_')} " + ' '.join(hashlib.sha256(f'l15n|{seed}|{q}|{x}'.encode('utf-8')).hexdigest()[:12] for x in v))
    sys.stdout.flush()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Сквозной запуск английской цепочки на готовых прогонах парсеров')
    ap.add_argument('--job', default=os.path.join('ops', 'chain_en_job.json'))
    ap.add_argument('--seeds-file', default=os.path.join('ops', 'chain_en_seeds.json'))
    ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    path = lambda p: p if os.path.isabs(p) else os.path.join(ROOT, p)
    job = json.load(open(path(a.job), encoding='utf-8'))
    table = json.load(open(path(a.seeds_file), encoding='utf-8'))['seeds']
    budget = Budget(float(job.get('budget_usd') or 0.0))
    print(f"{CHAIN_RUN_EN_BUILD}: сидов {len(job['seeds'])}, платные слои {job.get('paid') or 'нет'}, потолок ${budget.cap:.2f}, итог в {job.get('tag')}-…")
    try:
        for seed in job['seeds']:
            run_seed(seed, table[seed], job, a.out_base, budget)
            gc.collect()
    finally:
        print(f"РАСХОД: ${budget.spent:.4f} " + ' '.join(f"{k} ${v:.4f}" for k, v in budget.by.items()))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
