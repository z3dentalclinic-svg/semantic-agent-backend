"""
l3_control_en.py — контроль после L3: голосование моделей. Второе мнение — по каждому ключу, третье — где мнения разошлись.

Зачем. До этого слоя судьбу ключа решает одна модель: принятый — судья L2.5 (Luna), спорный — L3 (Hydrogen). На границе
каждая из них ошибается по-своему, и повтор той же модели ошибку не находит: она случайная. Разные модели ошибаются в
разных ключах, поэтому расхождение двух моделей — готовый список мест, где кто-то из них неправ.

Как.
    1. Вторая модель (SECOND_SPEC, Terra) проверяет ВСЕ ключи, которые прошли через модели: оставленные и удалённые L3.
       Инструкция, справка и уточнения — те же, что у L3.
    2. Совпала с прежним решением — решение остаётся. Разошлись — спрашиваются остальные модели (ARBITERS): Hydrogen, если
       он этот ключ ещё не видел, и Astra.
    3. Голоса складываются. Решение, с которым ключ пришёл, отменяется, только если против него на два голоса больше
       (3:1 и сильнее); если перевес против в один голос или голоса поровну — ключ спорный; если большинство за прежнее
       решение — оно остаётся.
Голос судьи L2.5 считается, только если в ключе есть все уточнения сида: про уточнения судья не знает, их проверяет код.
Ключи, срезанные бесплатными слоями (L0–L2), сюда не попадают. Нет ответа модели — нет голоса.

Замер 23.12.2026, 03:00 (пять сидов, 6 825 ключей): Terra разошлась с итогом L3 в 256 ключах (3,8 %); из 201 «годного»
с её возражением арбитры подтвердили как мусор 105 (насосы для горячей воды и сушилки, «6 what is the purpose of…»,
«samsung s21 screen type»), спорными оставили 62. Цена — 12 центов за 1 000 ключей.

Версия control_en_0.1 (23.12.2026, 03:20) — первая сборка: решало простое большинство.
Версия control_en_0.2 (23.12.2026, 03:50) — перевеса в один голос мало, чтобы отменить решение: такие ключи идут в
    спорные. Просмотрены все 191 такой ключ на 12 сидах: среди удалённых 2:1 были «does avis require a deposit to rent a
    car» и «how does ibuprofen relieve inflammation», среди возвращённых 2:1 — «centra ibuprofen» и «solar panels navan»
    (в разметке такие — спорные). Откат: MARGIN = 1.
В цепочку сервиса НЕ подключён.
"""
import collections
import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

# CONTROL_EN_BUILD = "control_en_0.1"    # простое большинство
CONTROL_EN_BUILD = "control_en_0.2"      # отменить решение может только перевес в MARGIN голосов

SECOND_SPEC = "gpt-6.1-terra:medium"                                   # второе мнение: все ключи
ARBITERS: Tuple[str, ...] = ("gemini-4-hydrogen:low", "gpt-6.3-astra:low")   # третье и четвёртое: только расхождения
JUDGE = "судья L2.5"
MARGIN = 2                   # на сколько голосов больше должно быть против прежнего решения, чтобы его отменить (0.1 — 1)

# ask(ключи, модель) → (ответы 1 / 0 / None в том же порядке, учёт {"cost_usd": …, "errors": […]})
Ask = Callable[[List[str], str], Tuple[List[Optional[int]], Dict[str, Any]]]


@dataclass
class ControlConfigEN:
    second_spec: str = SECOND_SPEC
    arbiters: Tuple[str, ...] = field(default_factory=lambda: ARBITERS)
    margin: int = MARGIN


def count_votes(votes: Iterable[int], before: str = 'VALID', margin: int = 0) -> str:
    """Итог голосования. before — решение, с которым ключ пришёл (VALID или TRASH)."""
    v = [x for x in votes if x in (0, 1)]
    yes, no = sum(v), len(v) - sum(v)
    # return 'VALID' if yes > no else 'TRASH' if no > yes else 'GREY'      (до 0.2)
    pro, con, other = (yes, no, 'TRASH') if before == 'VALID' else (no, yes, 'VALID')
    return before if pro > con else other if con - pro >= max(1, margin or MARGIN) else 'GREY'


def _kw(item: Any) -> str:
    return str(item.get('keyword') or item.get('query') or '') if isinstance(item, dict) else str(item)


def apply_control_en(result: Dict[str, Any], ask: Ask, first: Dict[str, Dict[str, int]], config: Optional[ControlConfigEN] = None) -> Dict[str, Any]:
    """Голосование по ключам result["keywords"] и по удалённым L3 (result["anchors"] с пометкой L3_TRASH).

    first — уже поданные голоса: {ключ: {"судья L2.5": 1, "gemini-4-hydrogen:low": 0}}; ключ без единого голоса не трогается.
    Пишет result["_control_trace"] = [{keyword, before, label, votes}] и result["control_stats"]."""
    cfg = config or ControlConfigEN()
    before = {_kw(x): 'VALID' for x in result.get('keywords') or []}
    cut = {a['keyword']: a for a in result.get('anchors') or [] if isinstance(a, dict) and a.get('anchor_reason') == 'L3_TRASH'}
    before.update({k: 'TRASH' for k in cut})
    keys = [k for k in before if first.get(k)]
    votes = {k: dict(first[k]) for k in keys}
    st: Dict[str, Any] = {'build': CONTROL_EN_BUILD, 'second': cfg.second_spec, 'checked': len(keys), 'cost_usd': 0.0, 'errors': [], 'asked': {}}

    def run(spec: str, part: List[str]) -> None:
        if not part:
            return
        got, s = ask(part, spec)
        st['cost_usd'] += float(s.get('cost_usd') or 0.0)
        st['errors'] += list(s.get('errors') or [])
        st['asked'][spec] = st['asked'].get(spec, 0) + len(part)
        for k, v in zip(part, got):
            if v in (0, 1):
                votes[k][spec] = v

    run(cfg.second_spec, [k for k in keys if cfg.second_spec not in votes[k]])
    # расхождение — второе мнение против решения, с которым ключ пришёл
    split = [k for k in keys if votes[k].get(cfg.second_spec) is not None and (votes[k][cfg.second_spec] == 1) != (before[k] == 'VALID')]
    for spec in cfg.arbiters:
        run(spec, [k for k in split if spec not in votes[k]])

    label = dict(before)
    for k in split:
        label[k] = count_votes(votes[k].values(), before[k], cfg.margin)
    moved = collections.Counter(f'{before[k]}→{label[k]}' for k in split)
    result['keywords'] = [x for x in result.get('keywords') or [] if label.get(_kw(x)) == 'VALID'] + [k for k in keys if before[k] == 'TRASH' and label[k] == 'VALID']
    result['keywords_grey'] = list(result.get('keywords_grey') or []) + [k for k in keys if label[k] == 'GREY']
    result['anchors'] = [a for a in result.get('anchors') or [] if not (isinstance(a, dict) and a.get('anchor_reason') == 'L3_TRASH' and label.get(a['keyword']) != 'TRASH')]
    result['anchors'] += [{'keyword': k, 'anchor_reason': 'CONTROL_TRASH', 'votes': votes[k]} for k in keys if before[k] == 'VALID' and label[k] == 'TRASH']
    result['_control_trace'] = [{'keyword': k, 'before': before[k], 'label': label[k], 'votes': votes[k]} for k in keys]
    st.update({'split': len(split), 'moved': dict(moved), 'valid': len(result['keywords']), 'grey': len(result['keywords_grey']),
               'cost_usd': round(st['cost_usd'], 6), 'errors': sorted(set(e for e in st['errors'] if e))[:3]})
    result['control_stats'] = st
    return result


def first_votes(judge_trace: Sequence[Dict[str, Any]], l3_trace: Sequence[Dict[str, Any]], yes_min: int = 90, no_max: int = 10,
                missing: Callable[[str], bool] = lambda k: False) -> Dict[str, Dict[str, int]]:
    """Голоса, поданные до контроля: судья L2.5 (оценка 0…100) и L3 (1 / 0). missing(ключ) — в ключе нет уточнения сида."""
    out: Dict[str, Dict[str, int]] = collections.defaultdict(dict)
    for t in judge_trace or []:
        s = t.get('model_score')
        if s is not None and not missing(t['keyword']):
            if s >= yes_min:
                out[t['keyword']][JUDGE] = 1
            elif s <= no_max:
                out[t['keyword']][JUDGE] = 0
    for t in l3_trace or []:
        if t.get('binary') in (0, 1):
            out[t['keyword']][str(t.get('source') or 'L3')] = t['binary']
    return dict(out)
