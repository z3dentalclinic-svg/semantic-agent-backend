"""
group_check_en.py — сверка групп: про одинаковые запросы — одно решение.

Зачем. Судья L2.5 и модель L3 решают по одному ключу и на границе колеблются: «how to put iphone in repair mode» —
годный, «exit iphone repair mode» — мусор; «what is a heat pump in an ev» — то так, то этак. Отдельный ключ при этом
разобран верно или неверно случайно, а всю тему «repair mode» решить можно один раз и для всех.

Как. Код собирает из всех ключей, которые прошли через модели, группы: общее слово или устойчивое сочетание рядом с
сидом (те же слова, что в seed_tails_en). Для каждой группы известно, сколько её ключей оставлено и сколько убрано.
Сильная модель один раз на сид смотрит на группы с примерами из обеих корзин и отвечает по каждой группе целиком:
    1 — с этим словом человек ищет то же, что в сиде;
    0 — это слово делает запрос другим;
    ? — по одному слову не решить, оставить решения по ключам.
Затем группы, где ответ что-то меняет, модель проверяет второй раз — на других примерах и в другом порядке. Действует
только ответ, повторённый дважды.

Что меняется в итоге:
    • 0 дважды — оставленные ключи группы уходят в спорные с пометкой темы (0.2; в 0.1 — в мусор): решение по целой теме
      остаётся за человеком, в таблице групп видно, сколько ключей за ней стоит;
    • 1 дважды — убранные ключи группы попадают в список «вернуть»; возвращает их вызывающий код, если у ключа нет
      другой причины быть мусором (другая группа с ответом 0 или ?, нет уточнения сида).
Списков слов в коде нет: группы берутся из сбора, решает модель, таблица групп остаётся в файле — её видно глазами.

Версия groups_en_0.1 (23.12.2026, 02:50) — первая сборка.
Версия groups_en_0.2 (23.12.2026, 03:55) — в инструкцию добавлен язык поиска: слово другого языка («kedai repair iphone
    ampang», «harga repair iphone») делает запрос чужим, имена, фирмы и места — нет. Группы с ответом 0 — в спорные.
    Списки оставленных и убранных ключей берутся после голосования (l3_control_en), спорные в группы не входят.
Версия groups_en_0.3 (23.12.2026, 04:45) — решение по теме помнится (known): при следующем прогоне сида модель спрашивается
    только о новых темах и о тех, где число оставленных или убранных ключей заметно изменилось.
В цепочку сервиса НЕ подключён.
"""
import collections
import hashlib
import importlib.util
import logging
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

logger = logging.getLogger(__name__)

# GROUPS_EN_BUILD = "groups_en_0.1"
# GROUPS_EN_BUILD = "groups_en_0.2"    # язык поиска в инструкции; группа с ответом 0 — в спорные, а не в мусор
GROUPS_EN_BUILD = "groups_en_0.3"      # решения по темам помнятся между прогонами

MIN_KEYS = 4                 # группа — слово или сочетание, которое стоит не меньше чем в стольких ключах
MAX_GROUPS = 600             # самых больших групп на сид
EXAMPLES = 4                 # примеров из каждой корзины при первом вопросе
EXAMPLES_2 = 8               # …и при повторном
BATCH = 40                   # групп в одном запросе к модели
THREADS = 8
KNOWN_DRIFT = 0.15           # тема спрашивается заново, если число её ключей в корзине изменилось больше чем на такую долю (и больше чем на 3)
MODEL, EFFORT = "gpt-6.3-astra", "low"


def _load(name: str, filename: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, os.path.join(os.path.dirname(os.path.abspath(__file__)), filename))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


_tails = _load('seed_tails_en', 'seed_tails_en.py')
_tok = _tails._tok

SYSTEM_GROUPS_RU = """Мы чистим список подсказок Google, собранных по исходной фразе SEED: нужны только запросы людей, которым нужно то же, что в SEED. Проверяющая модель решала по каждому запросу отдельно и про похожие запросы решала то так, то этак. Ниже — справка о SEED и группы запросов с общим словом: сколько запросов оставлено и сколько убрано, с примерами.

Реши про каждую группу целиком:
1 — человек ищет то же, что в SEED: слово лишь уточняет запрос или называет то же самое иначе;
0 — это слово делает запрос другим: другой предмет, другое действие, другая потребность — или запрос не на английском языке (имена, фирмы и места не в счёт);
? — по этому слову решить нельзя: с ним бывают и такие, и такие запросы.
Смотри на смысл примеров, а не на то, сколько запросов оставлено. Примеры, испорченные по другой причине, не в счёт.

Ответ — по строке на каждую группу, без пояснений: номер, двоеточие и 1, 0 или ?."""


def _h(*parts) -> str:
    return hashlib.sha256('|'.join(str(p) for p in parts).encode('utf-8')).hexdigest()


def groups_of(verdict: Dict[str, int], seed_forms: Set[str], function_words: Set[str],
              is_place: Optional[Callable[[str], bool]] = None, negations: Iterable[str] = (),
              min_keys: int = MIN_KEYS, max_groups: int = MAX_GROUPS) -> List[Dict[str, Any]]:
    """Группы ключей по общему слову. verdict: {ключ: 1 оставлен / 0 убран}.
    → [{term, keep: [ключи], cut: [ключи]}], по убыванию размера."""
    save = _tails.MIN_DF, _tails.MIN_SHARE
    _tails.MIN_DF, _tails.MIN_SHARE = min_keys, 0.0          # здесь важны и небольшие группы
    try:
        terms = _tails.tail_terms(verdict, seed_forms, function_words, is_place, max_terms=max_groups, negations=negations)
    finally:
        _tails.MIN_DF, _tails.MIN_SHARE = save
    first: Dict[str, List[Tuple[str, ...]]] = collections.defaultdict(list)
    for t, _n in terms:
        g = tuple(t.split())
        first[g[0]].append(g)
    rows: Dict[Tuple[str, ...], Dict[str, Any]] = {tuple(t.split()): {'term': t, 'keep': [], 'cut': []} for t, _n in terms}
    for k, v in verdict.items():
        T = _tok(k)
        seen = set()
        for i, t in enumerate(T):
            for g in first.get(t, ()):
                if g not in seen and tuple(T[i:i + len(g)]) == g:
                    seen.add(g)
                    rows[g]['keep' if v else 'cut'].append(k)
    return [r for r in rows.values() if len(r['keep']) + len(r['cut']) >= min_keys]


def _examples(keys: Sequence[str], n: int, salt: str) -> List[str]:
    """Примеры группы: самый короткий ключ и ещё несколько — вразброс (порядок по отпечатку, всегда один и тот же)."""
    if len(keys) <= n:
        return sorted(keys, key=lambda k: (len(k), k))
    short = min(keys, key=lambda k: (len(k), k))
    rest = sorted((k for k in keys if k != short), key=lambda k: _h(salt, k))
    return [short] + rest[:n - 1]


def group_line(i: int, g: Dict[str, Any], n: int, salt: str) -> str:
    parts = [f"{i}. {g['term']}"]
    if g['keep']:
        parts.append(f"оставлено {len(g['keep'])}: " + '; '.join(_examples(g['keep'], n, salt)))
    if g['cut']:
        parts.append(f"убрано {len(g['cut'])}: " + '; '.join(_examples(g['cut'], n, salt)))
    return ' | '.join(parts)


def build_request(seed: str, card_lines: Sequence[str], groups: Sequence[Dict[str, Any]], n: int, salt: str) -> str:
    return '\n'.join([f'SEED: "{seed}"', 'Справка о SEED:', *card_lines, '', 'Группы:']
                     + [group_line(i, g, n, salt) for i, g in enumerate(groups, 1)])


def parse_reply(text: str, n: int) -> Optional[List[str]]:
    """«12: 0» → ответы по порядку; не все группы получили ответ — None."""
    out: Dict[int, str] = {}
    for m in re.finditer(r'^\s*(\d+)\s*[:.)\-—]+\s*([01?])\s*\.?\s*$', text or '', re.M):
        out[int(m[1])] = m[2]
    return [out[i] for i in range(1, n + 1)] if all(i in out for i in range(1, n + 1)) else None


def same_group(g: Dict[str, Any], old: Dict[str, Any]) -> bool:
    """Тема почти не изменилась с прошлого прогона — прежний ответ в силе."""
    n = len(g['keep']) + len(g['cut'])
    d = abs(len(g['keep']) - int(old['n_keep'])) + abs(len(g['cut']) - int(old['n_cut']))
    return d <= max(3, KNOWN_DRIFT * n) and bool(g['keep']) >= bool(old['n_keep']) and old.get('first') is not None


def groups_ctx(groups: Sequence[Dict[str, Any]], card_lines: Sequence[str], model: str, effort: str) -> str:
    """Отпечаток условий: те же группы, справка, модель и инструкция — готовый ответ можно взять из запаса."""
    return _h(GROUPS_EN_BUILD, SYSTEM_GROUPS_RU, model, effort, '\n'.join(card_lines), EXAMPLES, EXAMPLES_2, BATCH,
              '\n'.join(f"{g['term']}|{_h(*sorted(g['keep']))}|{_h(*sorted(g['cut']))}" for g in groups))[:16]


def _ask(groups: List[Dict[str, Any]], seed: str, card_lines: Sequence[str], call, prices, model: str, effort: str, key: str,
         n_examples: int, salt: str, timeout: int) -> Tuple[Dict[str, str], Dict[str, Any]]:
    """Ответы модели по группам: {слово: '1' / '0' / '?'}; группа без ответа отсутствует."""
    order = sorted(groups, key=lambda g: _h(salt, g['term']))
    parts = [order[i:i + BATCH] for i in range(0, len(order), BATCH)]
    st = {'cost_usd': 0.0, 'errors': [], 'requests': 0}

    def one(part):
        err, cost = '', 0.0
        for attempt in range(3):
            try:
                text, d = call(key, SYSTEM_GROUPS_RU, build_request(seed, card_lines, part, n_examples, salt), timeout, effort, model)
                cost += (int(d.get('prompt_tokens') or 0) * prices[0]
                         + (int(d.get('output_tokens') or 0) + int(d.get('thinking_tokens') or 0)) * prices[1]) / 1e6
                ans = parse_reply(text, len(part))
                if ans is not None:
                    return ans, cost, ''
                err = 'ответ не разобран'
            except Exception as e:  # noqa: BLE001
                err = str(e)[:160]
                time.sleep(2 * (attempt + 1))
        return None, cost, err

    out: Dict[str, str] = {}
    if parts:
        with ThreadPoolExecutor(max_workers=min(THREADS, len(parts))) as ex:
            for part, (ans, cost, err) in zip(parts, ex.map(one, parts)):
                st['cost_usd'] += cost
                st['requests'] += 1
                if ans is None:
                    st['errors'].append(err)
                    continue
                out.update({g['term']: a for g, a in zip(part, ans)})
    return out, st


def check_groups(verdict: Dict[str, int], seed: str, card_lines: Sequence[str], seed_forms: Set[str], function_words: Set[str],
                 call: Callable[..., Tuple[str, Dict[str, Any]]], prices: Tuple[float, float],
                 is_place: Optional[Callable[[str], bool]] = None, negations: Iterable[str] = (), model: str = MODEL, effort: str = EFFORT,
                 api_key: Optional[str] = None, timeout: int = 150, max_groups: int = MAX_GROUPS, min_keys: int = MIN_KEYS,
                 known: Optional[Dict[str, Dict[str, Any]]] = None) -> Dict[str, Any]:
    """Сверка групп одного сида. Ничего не удаляет сама: возвращает таблицу групп и список изменений.

    → {'groups': [{term, n_keep, n_cut, first, second, answer}], 'cut': {ключ: слово}, 'back': {ключ: слово}, cost_usd, errors}
    answer — '1' / '0', если ответ повторён дважды или менять нечего; '?' — решения по ключам остаются."""
    out: Dict[str, Any] = {'build': GROUPS_EN_BUILD, 'ok': False, 'groups': [], 'cut': {}, 'back': {}, 'cost_usd': 0.0, 'errors': [], 'sec': 0.0}
    key = (api_key or os.environ.get('OPENAI_API_KEY', '')).strip()
    if not key:
        out['errors'] = ['no_api_key']
        return out
    t0 = time.time()
    G = groups_of(verdict, seed_forms, function_words, is_place, negations, min_keys, max_groups)
    # a1, s1 = _ask(G, …); todo = […]; a2, s2 = _ask(todo, …); again = {…}                    (до 0.3: каждый раз все группы)
    old = {g['term']: known[g['term']] for g in G if g['term'] in (known or {}) and same_group(g, known[g['term']])}
    fresh = [g for g in G if g['term'] not in old]
    a1, s1 = _ask(fresh, seed, card_lines, call, prices, model, effort, key, EXAMPLES, 'первый', timeout)
    todo = [g for g in fresh if (a1.get(g['term']) == '0' and g['keep']) or (a1.get(g['term']) == '1' and g['cut'])]
    a2, s2 = _ask(todo, seed, card_lines, call, prices, model, effort, key, EXAMPLES_2, 'второй', timeout)
    again = {g['term'] for g in todo}
    for t, o in old.items():
        a1[t] = o['first']
        if o.get('second') is not None:
            a2[t] = o['second']
            again.add(t)
    out['reused_groups'] = len(old)
    final = {}
    for g in G:
        t = g['term']
        x, y = a1.get(t), a2.get(t)
        final[t] = '?' if x is None else (x if t not in again else (x if x == y else '?'))
        out['groups'].append({'term': t, 'n_keep': len(g['keep']), 'n_cut': len(g['cut']), 'first': x, 'second': y if t in again else None, 'answer': final[t]})
    for g in G:
        if final[g['term']] == '0':
            for k in g['keep']:
                out['cut'].setdefault(k, g['term'])
    for g in G:
        if final[g['term']] == '1':
            for k in g['cut']:
                out['back'].setdefault(k, g['term'])
    # ключ не возвращается, если в нём есть слово другой группы с ответом 0 или ? (там причина могла быть своя)
    bad = {k for g in G if final[g['term']] != '1' for k in g['cut']}
    out['back'] = {k: t for k, t in out['back'].items() if k not in bad}
    out['cost_usd'] = round(s1['cost_usd'] + s2['cost_usd'], 6)
    out['errors'] = sorted(set(s1['errors'] + s2['errors']))[:3]
    out['requests'] = s1['requests'] + s2['requests']
    out['sec'] = round(time.time() - t0, 1)
    out['ok'] = bool(a1) or not G
    return out
