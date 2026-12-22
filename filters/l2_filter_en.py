"""
l2_filter_en.py — английский L2: поднимает спорные ключи (GREY) в VALID по частоте слов хвоста в принятых ключах.

Принцип тот же, что у русского L2 (filters/l2_filter.py, рабочее правило R1 «PMI»):
    • L2 смотрит на спорные ключи, оставшиеся после L0 и L1.5;
    • ключ поднимается в VALID, если каждое знаменательное слово его хвоста встречается в хвостах
      принятых ключей этого же сбора не реже порога (log2(df + 1) ≥ 2,5 — то есть в пяти ключах и больше);
    • остальное остаётся в GREY (решает L3). В мусор L2 ничего не отправляет — как и русский L2 сейчас
      (правила «в мусор» по похожести там отключены).

Версия l2_en_0.4 (20.12.2026): добавлена проверка уточнителя сида (price, cost) — см. шаг 2б в classify.
Цифры ниже — проверка версии 0.3. Порог 2,5 — тот же, что в русском L2. Проверен на разметке Andrew
(260 ключей: L2 поднял 7, все отмечены им как нормальные) и на выборке поднятых ключей, размеченной Claude
по его мерке (185 ключей по 7 сидам: нормальных 173, спорных 10, мусорных 2). Прогон 13 сидов на сервере
20.12.2026 (L0 0.5, L1.5 0.2): из 12 242 спорных после L1.5 поднято 1 864.

Что сделано иначе, чем в русском L2, и почему:
  • Русский L2 разбирает ключи с найденным сидом (хвост = ключ минус сид), а ключи «сид не найден»
    пропускает. В английской цепочке L0 почти все ключи с найденным сидом принимает сам, и спорными
    остаются как раз ключи «сид не найден», прошедшие L1.5 (98% спорных). Поэтому английский L2
    разбирает их: хвост = слова ключа, не совпавшие со словами сида.
  • Частота считается только по принятым ключам (VALID после L0), а не «принятые + спорные», как в
    русском: иначе мусорное слово, которого много среди спорных (refurbished iphone …), поднимает само
    себя (в русском L2 от этого стоит отдельная защита R0).
  • Чтобы ключ можно было поднять, якоря сида должны быть названы прямо:
        предмет  — само слово сида, целиком и подряд (running shoes, heat pump — оба слова, определение прямо
                   перед предметом; «shoes for running» и «runners or shoes» не считаются); для сида с моделью —
                   модель (s21, 2850);
        действие — слово сида, его синоним по словарю WordNet (fix — repair, rental — hire) или близкое
                   слово, найденное L1.5 (replacement — repair); слово-замена, как и любое слово хвоста,
                   само должно быть частым в принятых ключах;
                   в сиде-вопросе (can you take …) вместо действия нужно хотя бы одно знаменательное
                   слово вопроса (take; worth или getting) — само или синоним по словарю;
        место    — место из сида обязательно (solicitors london);
        уточнитель — слово-уточнитель сида (price, cost; список — из меток парсера) или его синоним по словарю
                   (cost — price); без него ключ о другом («rtx 3060 12gb» при сиде «rtx 3060 price»);
        отрицание — если в сиде «no deposit», а в ключе «deposit» без отрицания — смысл обратный.
    Ключи, где предмет заменён близким словом (apple вместо iphone, lawyers вместо solicitors) или назван
    не полностью (runners, solar), L2 не поднимает: по частоте замену (apple phone) не отличить от
    другой вещи (ipad). Они остаются в GREY.
  • Морфологии (согласование прилагательного с сидом, R2.5 русского L2) нет: в английском
    прилагательные не согласуются. Токены «цифры + буквы» (R2.8) знаменательными словами не считаются —
    как и места, числа и служебные слова, они хвост не портят.
  • Мягкие минусы L0 (слово другого языка, буква без опоры, обрыв на предлоге) проверяются и для
    хвоста ключа «сид не найден»: с таким минусом ключ не поднимается. Ключи с найденным сидом,
    которые L0 оставил спорными из-за такого минуса, L2 не трогает.

Вход и выход — как у русского apply_l2_filter:
    result["keywords"]       += поднятые ключи (VALID)
    result["keywords_grey"]   → остаются спорные
    result["l2_stats"]        → input_grey, l0_valid_for_knn, l2_valid, l2_trash, l2_grey, reduction_pct; с версии 0.5 —
                                cond_far (ключей с пометкой L1.5 «условия нет»), cond_far_kept (из них подняты по частым
                                словам хвоста), cond_far_cut (в мусор: это и есть l2_trash; запись в l2_trace с label TRASH)
    result["l2_trace"]        → запись на каждый спорный ключ: keyword, tail, label, pmi, decision …
    result["l2_config"]       → порог и версия
Близкое к действию слово берётся из записей L1.5 (result["_l1_5_diag"]); без них такие ключи остаются в GREY.

Модуль не обращается к сети, не использует модель векторов и не меняет ключи. Списков слов ниши,
брендов и магазинов нет; сведения о словах — из словаря WordNet 3.0 (filters/en_wordnet_l15.json.gz).
"""
import collections
import logging
import math
import os
import sys
import time
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

try:
    from .l0_filter_en import (L0FilterEN, NEGATIONS, _DANGLING_END, _STRAND_PREP, _WH_START, _strip_pos)
    from .l1_5_filter_en import T_ACTION, _lemmas, is_synonym, seed_structure
except ImportError:                                        # запуск файлом, без пакета
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from l0_filter_en import (L0FilterEN, NEGATIONS, _DANGLING_END, _STRAND_PREP, _WH_START, _strip_pos)   # type: ignore
    from l1_5_filter_en import T_ACTION, _lemmas, is_synonym, seed_structure   # type: ignore

logger = logging.getLogger(__name__)

# L2_EN_BUILD = "l2_en_0.1"   # первая версия (20.12.2026): предмет считался названным, если оба его слова есть где угодно в ключе
# L2_EN_BUILD = "l2_en_0.2"   # 20.12.2026: предмет должен быть назван подряд; в сиде-вопросе поднимались ключи без слова вопроса
# L2_EN_BUILD = "l2_en_0.3"   # 20.12.2026: уточнитель сида (price, cost) не проверялся — L0 до версии 0.5 считал его необязательным
# L2_EN_BUILD = "l2_en_0.4"   # 20.12.2026: уточнитель сида из меток парсера обязателен; L2 только поднимал ключи, в мусор не отправлял
L2_EN_BUILD = "l2_en_0.5"     # 22.12.2026: ключ с пометкой L1.5 «уточнения сида нет и близкого условия нет» — поднять по частым словам хвоста или в мусор

# ── l2_en_0.5 (Andrew 22.12.2026) ──
# L1.5 (с версии 0.7) ключ без уточнения сида и без близкого к нему условия не режет, а помечает: diag["condition_zone"]
# = 'far'. Решение по такому ключу здесь:
#   • слова хвоста частые рядом с полным сидом (ключ поднят правилом частоты, шаг 6) — ключ идёт дальше как принятый:
#     «emergency tyre fitting near me» при сиде «mobile tyre fitting near me» (Andrew: «разве не релевантен?»). Валидом
#     его это не делает: в L2.5 ключ без слова-уточнения выше спорных не поднимается;
#   • в хвосте только места, числа и служебные слова («tyre fitting galway», «car hire dublin») — условию взяться
#     неоткуда, ключ идёт в мусор;
#   • ключ не поднят (редкие слова хвоста, нет якоря) — в мусор, как резал его L1.5 0.6.
# Без пометки (уточнения в справке нет, или L1.5 0.6 и раньше) ничего не меняется: в мусор L2 не отправляет.
# Откат к 0.4: COND_FAR_CUT = False.
COND_FAR_CUT = True

PMI_VALID = 2.5          # как в русском L2 (pmi_valid_threshold): log2(df + 1) ≥ 2,5 — слово есть в хвостах пяти принятых ключей


def lemma(word: str) -> str:
    """Начальная форма слова по словарю WordNet (fixing → fix, tyres → tyre); незнакомое слово — как есть."""
    w = _strip_pos(word)
    cand: Set[str] = set()
    for p in ('n', 'v'):
        cand.update(_lemmas(w, p))
    return sorted(cand, key=lambda t: (len(t), t))[0] if cand else w


class L2FilterEN:
    """Решение по спорным ключам одного сида. l0 — разбор сида и ключей из L0 (L0FilterEN после prepare);
    valid_keys — ключи, принятые L0; diag15 — {ключ: сведения L1.5} (поле diag записей result["_l1_5_diag"])."""

    def __init__(self, l0: L0FilterEN, valid_keys: Iterable[str], diag15: Optional[Dict[str, dict]] = None,
                 pmi_valid: float = PMI_VALID):
        self.f = l0
        self.st = seed_structure(l0)
        self.diag = diag15 or {}
        self.pmi_valid = pmi_valid
        self.geo_idx = [i for i in l0.CORE_IDX if l0.ROLE_AT[i] == 'geo']
        self._lem: Dict[str, str] = {}
        self.df: collections.Counter = collections.Counter()   # слово (начальная форма) → в хвостах скольких принятых ключей
        self.n_valid = 0
        for k in valid_keys:
            if not k:
                continue
            a = self._parse(k)
            if not a['found']:
                continue
            self.n_valid += 1
            for w in set(self.content(a)):
                self.df[w] += 1

    # ── разбор ключа ──────────────────────────────────────────────────────────────────────────────
    def _parse(self, key: str) -> dict:
        a = self.f._parsed.get(key)
        if a is None:
            a = self.f.parse(key)
            a['geo'] = self.f._geo_spans(a['T'])
            a['kind'] = self.f._kinds(a)
            self.f._parsed[key] = a
        return a

    def _lemma(self, w: str) -> str:
        if w not in self._lem:
            self._lem[w] = lemma(w)
        return self._lem[w]

    def content(self, a: dict) -> List[str]:
        """Знаменательные слова хвоста (начальные формы): не служебные, не места, не числа и не модели."""
        return [self._lemma(a['P'][i]) for i in a['tail_idx'] if a['kind'][i] == 'word']

    def _score(self, w: str) -> float:
        return math.log2(self.df.get(w, 0) + 1)

    def tail_problem(self, a: dict) -> str:
        """Мягкие минусы хвоста — те же, что в L0 (шаги 6 и 7): слово другого языка, буква без опоры, обрыв."""
        f, T, P = self.f, a['T'], a['P']
        for i in a['tail_idx']:
            kd = a['kind'][i]
            w = _strip_pos(P[i])
            if kd == 'letter':
                pair = max((f.pair_support.get(pr, 0) for pr in f._pairs(a, i)), default=0)
                if pair < f.PAIR_MIN:
                    return f"буква без опоры: «{T[i]}»"
            elif kd == 'word' and f._foreign(w):
                return f"слово другого языка: «{T[i]}»"
        li = len(T) - 1
        if li in a['tail_idx'] and a['kind'].get(li) != 'geo':
            last = _strip_pos(P[-1])
            ends = f.end_support.get((_strip_pos(P[-2]), last), 0) if len(P) >= 2 else 0
            if ends < f.PAIR_MIN and (last in _DANGLING_END or (last in _STRAND_PREP and _strip_pos(P[0]) not in _WH_START)):
                return f"обрыв: ключ кончается на «{T[-1]}»"
        return ''

    # ── якоря сида ────────────────────────────────────────────────────────────────────────────────
    def _object_named(self, a: dict) -> bool:
        """Предмет сида назван прямо и целиком; у сида с моделью предмет — сама модель."""
        f, st = self.f, self.st
        if f.MODEL_RX:
            return all(i in a['covered'] for i in f.MODEL_RX)
        o = st['object']
        if o is None:
            return True
        # return o in a['covered'] and all(m in a['covered'] for m in st['obj_mod'])   # l2_en_0.1
        # l2_en_0.2: определение предмета должно стоять прямо перед ним (running shoes). В 0.1 хватало обоих слов
        # где угодно в ключе, и поднимались «black shoes not runners», «runners or shoes», «shoes vs runners»
        # (выборка поднятых ключей 20.12.2026). Разорванный предмет остаётся в GREY — там и нормальные ключи
        # («shoes for running near me»), и мусор; отличить их по частоте нельзя.
        if o not in a['covered'] or any(m not in a['covered'] for m in st['obj_mod']):
            return False
        heads = [i for i, so in enumerate(a['seed_of']) if o in so]
        for m in st['obj_mod']:
            if not any((h - 1) >= 0 and m in a['seed_of'][h - 1] for h in heads):
                return False
        return True

    def _qualifier_named(self, a: dict, i: int) -> Optional[List[str]]:
        """Уточнитель сида (слово i) назван в ключе синонимом по словарю (cost — price): возвращает эти слова;
        None — не назван. Вопрос о цене «how much …» засчитывает сам L0 (с версии 0.6)."""
        q = _strip_pos(self.f.SW[i])
        P = [_strip_pos(p) for p in a['P']]
        syn = [w for j, w in enumerate(P) if a['kind'].get(j) == 'word' and not a['seed_of'][j] and is_synonym(w, q)]
        return syn or None

    def _action(self, a: dict, key: str) -> Tuple[str, List[str]]:
        """Чем доказано действие сида: ('word' | 'synonym' | 'close' | 'not_needed' | '', слова ключа, которые его несут)."""
        f, st = self.f, self.st
        act = st['action']
        if act is None or st['question']:
            return 'not_needed', []
        if act in a['covered']:
            return 'word', []
        words = [_strip_pos(a['P'][i]) for i in a['tail_idx'] if a['kind'][i] == 'word']
        syn = [w for w in words if is_synonym(w, f.SW[act])]
        if syn:
            return 'synonym', syn
        d = self.diag.get(key) or {}
        ac = d.get('action_closest')
        if d.get('action') == 'close' and ac and ac[1] and ac[0] >= T_ACTION:
            return 'close', str(ac[1]).split()
        return '', []

    # ── решение по ключу ──────────────────────────────────────────────────────────────────────────
    def classify(self, key: str) -> dict:
        f = self.f
        a = self._parse(key)
        tail = ' '.join(a['T'][i] for i in a['tail_idx'])
        dbg: Dict[str, Any] = {'pmi': 0.0, 'df': {}, 'missing': list(a['missing']), 'action': ''}

        def out(label: str, reason: str) -> dict:
            return {'keyword': key, 'tail': tail, 'label': label, 'decided_by': 'l2_en', 'reason': reason, 'debug': dbg}

        if a['found']:                                     # спорный из-за мягкого минуса L0 — решает L3
            return out('GREY', 'сид найден, мягкий минус L0 — L2 не разбирает')
        # 1. место сида
        if any(i not in a['covered'] for i in self.geo_idx):
            name = ' '.join(f.SW[i] for i in self.geo_idx)
            return out('GREY', f"нет места сида: «{name}»")
        # 2. предмет сида
        if not self._object_named(a):
            return out('GREY', 'предмет сида не назван прямо и целиком')
        # 2а. (l2_en_0.3, Andrew 20.12.2026: «мусор проходит — это плохо») Сид-вопрос: в ключе должно остаться хотя бы
        #     одно знаменательное слово вопроса (take у «can you take ibuprofen», worth или getting у «is it worth getting
        #     solar panels») — само или его синоним по словарю. В 0.2 поднимались ключи только с предметом
        #     («600mg ibuprofen», «how does ibuprofen pm work», «solar panels tuam»): тема та же, вопрос другой.
        #     Такие ключи остаются в GREY. Откат к 0.2: закомментировать этот блок.
        if self.st['question']:
            st = self.st
            intent = [i for i in f.CORE_IDX if f.ROLE_AT[i] == 'core' and i != st['object'] and i not in st['obj_mod']]
            if intent and not any(i in a['covered'] for i in intent):
                tw = [_strip_pos(a['P'][i]) for i in a['tail_idx'] if a['kind'][i] == 'word']
                if not any(is_synonym(w, f.SW[i]) for i in intent for w in tw):
                    return out('GREY', f"нет слова вопроса сида: «{' / '.join(f.SW[i] for i in intent)}»")
        # 2б. (l2_en_0.4, Andrew 20.12.2026) Уточнитель сида (price у «rtx 3060 price», cost у «how much does it cost
        #     to replace a boiler») с версии l0_en_0.6 обязателен. Здесь он может быть назван синонимом по словарю
        #     (cost — price); вопрос о цене «how much …» засчитывает сам L0. Ключ без уточнителя — о другом
        #     («rtx 3060 12gb», «is rtx 3060 worth it», «rtx 3060 ram size» — мусор) и остаётся в GREY.
        #     Откат к 0.3: закомментировать этот блок (и вернуть прежний список обязательных слов в L0).
        qual_words: List[str] = []                         # слова ключа, которыми назван уточнитель (cost вместо price)
        for i in f.CORE_IDX:
            if f.ROLE_AT[i] == 'qual' and i not in a['covered']:
                named = self._qualifier_named(a, i)
                if named is None:
                    return out('GREY', f"нет уточнителя сида: «{f.SW[i]}»")
                qual_words += named
        # 3. действие сида
        how, carriers = self._action(a, key)
        dbg['action'] = how
        if not how:
            return out('GREY', f"нет действия сида: «{f.SW[self.st['action']]}»")
        # 4. отрицание сида пропало, а слово, к которому оно относится, в ключе есть — смысл обратный
        for i in f.CORE_IDX:
            if f.ROLE_AT[i] == 'neg' and i not in a['covered']:
                nxt = [j for j in f.CORE_IDX if j > i]
                if nxt and nxt[0] in a['covered'] and not any(_strip_pos(p) in NEGATIONS for p in a['P']):
                    return out('GREY', f"нет отрицания сида: «{f.SW[i]} {f.SW[nxt[0]]}»")
        # 5. мягкие минусы хвоста (как в L0)
        tp = self.tail_problem(a)
        if tp:
            return out('GREY', tp)
        # 6. частота слов хвоста в принятых ключах
        words = self.content(a)
        # Синоним действия по словарю (rental, fix) — такое же слово хвоста, как остальные: тоже должен быть частым.
        # Проба «синоним от частоты освобождён» подняла французские запросы («reparation iphone lyon 6»): reparation —
        # словарный синоним repair, но в принятых ключах его почти нет. Поэтому освобождения нет.
        skip: Set[str] = set()
        # l2_en_0.3: слово хвоста, которое есть само слово сида в другой форме (taken — take: неправильный глагол,
        # список форм сида его не знает), редким не считается — это не новое слово.
        skip |= {self._lemma(f.SW[i]) for i in f.CORE_IDX}
        skip |= {self._lemma(w) for w in qual_words}       # l2_en_0.4: синоним уточнителя (cost — price) — то же слово сида, не новое
        if how == 'close':                                 # близкое слово доказано только моделью — оно само должно быть частым
            rare = [w for w in carriers if self._score(self._lemma(w)) < self.pmi_valid]
            if rare:
                return out('GREY', f"слово вместо действия сида редкое: «{' '.join(rare)}»")
        scored = [w for w in words if w not in skip]
        dbg['df'] = {w: self.df.get(w, 0) for w in words}
        if not scored:
            dbg['pmi'] = None
            return out('VALID', 'якоря сида названы; в хвосте только места, числа и служебные слова')
        pmi = min(self._score(w) for w in scored)
        dbg['pmi'] = round(pmi, 3)
        if pmi >= self.pmi_valid:
            return out('VALID', f"PMI {pmi:.2f} >= {self.pmi_valid}: слова хвоста частые в принятых ключах")
        rare = [w for w in scored if self._score(w) < self.pmi_valid]
        return out('GREY', f"PMI {pmi:.2f} < {self.pmi_valid}: редкие слова хвоста — {', '.join(rare[:3])}")


def _text(it: Any) -> str:
    if isinstance(it, str):
        s = it
    else:
        s = it.get('query') or it.get('keyword') or ''
    return ' '.join(str(s).strip().lower().split())


def apply_l2_filter_en(prev_result: Dict[str, Any], seed: str, forms: Optional[Dict[str, Set[str]]] = None,
                       geo: Any = None, qualifiers: Optional[Iterable[str]] = None,
                       evidence: Optional[Dict[str, dict]] = None, l0: Optional[L0FilterEN] = None,
                       pmi_valid: float = PMI_VALID) -> Dict[str, Any]:
    """Английский L2 для ключей одного сида. Интерфейс — как у русского apply_l2_filter.

    forms, geo, qualifiers, evidence — те же, что получил L0 (apply_l0_filter_en); можно передать готовый разбор l0
    (L0FilterEN после prepare) — тогда опора букв и концовок считается ровно по тем же ключам, что в L0.
    """
    t0 = time.perf_counter()
    grey = list(prev_result.get('keywords_grey', []) or [])
    valid = list(prev_result.get('keywords', []) or [])
    stats = {'build': L2_EN_BUILD, 'input_grey': len(grey), 'l0_valid_for_knn': 0, 'l2_valid': 0, 'l2_trash': 0,
             'l2_grey': len(grey), 'reduction_pct': 0}
    prev_result['l2_stats'] = stats
    prev_result['l2_config'] = {'pmi_valid_threshold': pmi_valid, 'build': L2_EN_BUILD}
    prev_result.setdefault('l2_trace', [])
    if not grey:
        return prev_result
    gkeys = [_text(it) for it in grey]
    vkeys = [_text(it) for it in valid]
    if l0 is None:
        allk = [k for k in vkeys + gkeys if k]
        l0 = L0FilterEN(seed, forms=forms, geo=geo, keys_for_forms=allk, qualifiers=qualifiers)
        l0.prepare(allk, evidence)
    diag15 = {}
    for rec in prev_result.get('_l1_5_diag', []) or []:
        if isinstance(rec, dict) and rec.get('keyword'):
            diag15[rec['keyword']] = rec.get('diag') or {}
    flt = L2FilterEN(l0, vkeys, diag15, pmi_valid)
    stats['l0_valid_for_knn'] = flt.n_valid
    up, kept, trace = [], [], []
    cut: List[Any] = []                                    # l2_en_0.5: ключи без уточнения сида и без близкого условия
    stats.update({'cond_far': 0, 'cond_far_kept': 0, 'cond_far_cut': 0})
    for it, k in zip(grey, gkeys):
        if not k:
            kept.append(it)
            continue
        r = flt.classify(k)
        d = r['debug']
        label, reason, cond = r['label'], r['reason'], ''
        d15 = diag15.get(k) or {}
        if COND_FAR_CUT and d15.get('condition_zone') == 'far':   # l2_en_0.5
            stats['cond_far'] += 1
            if label == 'VALID' and d['pmi'] is not None:  # поднят правилом частоты: в хвосте есть слова, частые рядом с полным сидом
                cond = 'kept_frequent'
                stats['cond_far_kept'] += 1
            else:
                cond = 'cut_places_only' if label == 'VALID' else 'cut_not_raised'
                stats['cond_far_cut'] += 1
                worst = min(d15.get('condition') or [('', 0.0)], key=lambda x: x[1])
                why = 'в хвосте только места, числа и служебные слова' if label == 'VALID' else reason
                label, reason = 'TRASH', f"нет уточнения сида «{worst[0]}» и близкого к нему условия; {why}"
        # rec = {'keyword': k, 'tail': r['tail'], 'label': r['label'], 'pmi': d['pmi'] if d['pmi'] is not None else 0,   (l2_en_0.4)
        rec = {'keyword': k, 'tail': r['tail'], 'label': label, 'pmi': d['pmi'] if d['pmi'] is not None else 0,
               'knn_score': 0.0, 'morph_score': 0.0, 'morph_detail': '', 'ref_overlap': [], 'spec_token': '',
               # 'l0_pos': [], 'l0_neg': [], 'decision': r['reason'], 'df': d['df'], 'missing': d['missing'],             (l2_en_0.4)
               'l0_pos': [], 'l0_neg': [], 'decision': reason, 'df': d['df'], 'missing': d['missing'],
               'action': d['action'], 'decided_by': 'l2_en'}
        if cond:
            rec['condition'] = cond
        trace.append(rec)
        if isinstance(it, dict):
            it = dict(it)
            # it['l2'] = {'label': r['label'], …, 'decision': r['reason']}                                                (l2_en_0.4)
            it['l2'] = {'label': label, 'pmi': rec['pmi'], 'knn_score': 0.0, 'morph_score': 0.0, 'morph_detail': '',
                        'ref_overlap': [], 'spec_token': '', 'decision': reason}
        # (up if r['label'] == 'VALID' else kept).append(it)                                                             (l2_en_0.4)
        (up if label == 'VALID' else cut if label == 'TRASH' else kept).append(it)
    seen: Set[str] = set()
    merged = []
    for it in valid + up:                                  # как в русском L2: без повторов, порядок сохраняется
        k = _text(it)
        if k and k not in seen:
            seen.add(k)
            merged.append(it)
    prev_result['keywords'] = merged
    prev_result['keywords_grey'] = kept
    prev_result['keywords_grey_count'] = len(kept)
    prev_result['l2_trace'] = list(prev_result.get('l2_trace') or []) + trace
    stats['l2_valid'] = len(up)
    stats['l2_trash'] = len(cut)                           # l2_en_0.5 (до этого всегда 0)
    stats['l2_grey'] = len(kept)
    stats['reduction_pct'] = round((1 - len(kept) / len(grey)) * 100, 1) if grey else 0
    prev_result.setdefault('_filter_timings', {})['l2_en'] = {'total': round(time.perf_counter() - t0, 3), 'build': L2_EN_BUILD}
    # logger.info(f"[L2/EN] {seed!r}: спорных {len(grey)}, поднято в VALID {len(up)}, осталось в GREY {len(kept)}")   (l2_en_0.4)
    logger.info(f"[L2/EN] {seed!r}: спорных {len(grey)}, поднято в VALID {len(up)}, осталось в GREY {len(kept)}, "
                f"без уточнения сида в мусор {len(cut)}")
    return prev_result
