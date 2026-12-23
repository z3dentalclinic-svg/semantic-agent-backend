"""
rescue_names_en.py — возврат из мусора ключей, где предмет или действие сида названы другим словом.

Зачем. L1.5 отправляет в мусор ключ, в котором нет предмета сида («нет предмета») или его действия («нет действия»).
Правило верное, но люди называют то же самое по-разному: «can you take nurofen with lemsip» — это тот же ибупрофен,
«mobile puncture repair near me» — та же выездная услуга, «iphone service center» — тот же ремонт, «pv panels» — те же
солнечные панели. Близость векторов таких пар не видит: nurofen и ibuprofen для неё — два разных слова.
Аудит 23.12.2026 (вторая модель проверила весь мусор бесплатных слоёв, 14 тысяч ключей на 13 сидах): других заметных
потерь в этом мусоре нет, а эти — до 60 % мусора у сида «can you take ibuprofen».

Как. Код собирает слова из таких ключей (чаще встретившиеся — выше) и один раз на сид спрашивает сильную модель, какие из
них — тот же предмет или то же действие под другим именем. Ключи с этими словами возвращаются в СПОРНЫЕ: решает L3 и
голосование, сам фильтр ничего не принимает. Отдельно, без модели: предмет сида, написанный раздельно («i phone repair»).
Списков слов в коде нет.

Версия rescue_en_0.1 (23.12.2026, 04:35) — первая сборка: ibuprofen вернул 363 ключа (nurofen, advil, motrin…), из них годных 349.
Версия rescue_en_0.2 (23.12.2026, 04:55) — в строку «Предмет» добавлены слова, по которым предмет ясен без названия:
    «mobile puncture repair near me» при сиде «mobile tyre fitting near me» (шины не названы, но прокол бывает у шины).
В цепочку сервиса НЕ подключён.
"""
import importlib.util
import logging
import os
import re
import sys
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

logger = logging.getLogger(__name__)

# RESCUE_EN_BUILD = "rescue_en_0.1"
RESCUE_EN_BUILD = "rescue_en_0.2"      # и слова, по которым предмет ясен без названия

MAX_TERMS = 170              # сколько слов показать модели из каждого списка
MIN_DF = 3                   # слово встретилось не меньше чем в стольких ключах
MIN_KEYS = 8                 # меньше ключей в списке — модель не спрашиваем
JOIN_MIN = 5                 # раздельно написанный предмет ищем, если в слове сида не меньше стольких букв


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

SYSTEM_RU = """Мы чистим список подсказок Google, собранных по исходной фразе SEED. Часть запросов отброшена: в них не назван предмет или действие SEED. Но люди называют то же самое и другими словами. Ниже — справка о SEED и слова из отброшенных запросов; число — сколько запросов с этим словом.

Ответ — ровно такие строки, без вступлений и пояснений:
{lines}Бери слова только из своего списка, точно как в нём, через запятую. Более общее слово (так называют и другое) и похожее, но другое — не выписывай. Сомневаешься — не выписывай. Нечего выписать — напиши «нет»."""
# LINE_OBJ = "Предмет: <слова первого списка, которыми называют именно «{w}»: другое имя, торговая марка того же, сокращение, региональное слово>\n"   (до 0.2)
LINE_OBJ = ("Предмет: <слова первого списка, которыми называют именно «{w}» (другое имя, торговая марка того же, сокращение, региональное слово), "
            "и слова, по которым ясно, что речь именно о «{w}», хотя он не назван>\n")
LINE_ACT = "Действие: <слова второго списка, которыми называют то же, что «{w}»: синоним, другая форма, та же услуга под другим именем>\n"


def lost_terms(keys: Iterable[str], seed_forms: Set[str], function_words: Set[str],
               is_place: Optional[Callable[[str], bool]] = None, negations: Iterable[str] = ()) -> List[Tuple[str, int]]:
    save = _tails.MIN_DF, _tails.MIN_SHARE
    _tails.MIN_DF, _tails.MIN_SHARE = MIN_DF, 0.0
    try:
        return _tails.tail_terms(keys, seed_forms, function_words, is_place, max_terms=MAX_TERMS, negations=negations)
    finally:
        _tails.MIN_DF, _tails.MIN_SHARE = save


def build_request(seed: str, card_lines: Sequence[str], obj: str, act: str, terms_obj: Sequence[Tuple[str, int]],
                  terms_act: Sequence[Tuple[str, int]]) -> Tuple[str, str]:
    lines = (LINE_OBJ.format(w=obj) if terms_obj else '') + (LINE_ACT.format(w=act) if terms_act else '')
    parts = [f'SEED: "{seed}"', 'Справка о SEED:', *card_lines]
    if terms_obj:
        parts += ['', f'Первый список — слова из запросов, где нет «{obj}»:', _tails._fmt(terms_obj)]
    if terms_act:
        parts += ['', f"{'Второй' if terms_obj else 'Второй (первого нет)'} список — слова из запросов, где нет «{act}»:", _tails._fmt(terms_act)]
    return SYSTEM_RU.format(lines=lines), '\n'.join(parts)


def parse_reply(text: str, terms_obj: Iterable[str], terms_act: Iterable[str]) -> Dict[str, List[str]]:
    res: Dict[str, List[str]] = {'object': [], 'action': [], 'dropped': []}
    lists = {'object': {' '.join(_tok(t)): t for t in terms_obj}, 'action': {' '.join(_tok(t)): t for t in terms_act}}
    for ln in (text or '').splitlines():
        head, _, body = ln.strip().lstrip('—-• ').partition(':')
        which = {'предмет': 'object', 'действие': 'action'}.get(head.strip().lower())
        body = body.strip().rstrip('.')
        if not which or not body or (body.lower().startswith('нет') and len(body) <= 6):
            continue
        for item in re.split(r'[,;]', body):
            t = ' '.join(_tok(re.sub(r'\s\d+$', '', item.strip())))
            if not t:
                continue
            if t in lists[which]:
                if lists[which][t] not in res[which]:
                    res[which].append(lists[which][t])
            else:
                res['dropped'].append(t)
    return res


def make_names(seed: str, card_lines: Sequence[str], obj: str, act: str, terms_obj: Sequence[Tuple[str, int]], terms_act: Sequence[Tuple[str, int]],
               call: Callable[..., Tuple[str, Dict[str, Any]]], prices: Tuple[float, float], model: str, effort: str = 'low',
               api_key: Optional[str] = None, timeout: int = 90) -> Dict[str, Any]:
    """Один вызов сильной модели (call — _call_openai из l2_5_filter_en). Исключений не бросает."""
    out: Dict[str, Any] = {'build': RESCUE_EN_BUILD, 'seed': seed, 'ok': False, 'model': f'{model}:{effort}', 'obj': obj, 'act': act, 'object': [], 'action': [],
                           'dropped': [], 'terms': [len(terms_obj), len(terms_act)], 'cost_usd': 0.0, 'error': '', 'reply': ''}
    if not terms_obj and not terms_act:
        out['ok'] = True
        return out
    key = (api_key or os.environ.get('OPENAI_API_KEY', '')).strip()
    if not key:
        out['error'] = 'no_api_key'
        return out
    system, user = build_request(seed, card_lines, obj, act, terms_obj, terms_act)
    for attempt in range(3):
        try:
            text, d = call(key, system, user, timeout, effort, model)
            out['cost_usd'] = round(out['cost_usd'] + (int(d.get('prompt_tokens') or 0) * prices[0]
                                                       + (int(d.get('output_tokens') or 0) + int(d.get('thinking_tokens') or 0)) * prices[1]) / 1e6, 6)
            out.update(parse_reply(text, [t for t, _n in terms_obj], [t for t, _n in terms_act]))
            out['reply'], out['ok'], out['error'] = text, True, ''
            return out
        except Exception as e:  # noqa: BLE001
            out['error'] = str(e)[:200]
            time.sleep(2 * (attempt + 1))
    return out


def _has(T: List[str], phrase: str) -> bool:
    g = phrase.split()
    return any(T[i:i + len(g)] == g for i in range(len(T) - len(g) + 1))


def split_object(key: str, words: Iterable[str]) -> Optional[str]:
    """Слово предмета, написанное раздельно: «i phone repair cork» → iphone."""
    T = _tok(key)
    long = {w for w in words if len(w) >= JOIN_MIN}
    for i in range(len(T) - 1):
        if T[i] + T[i + 1] in long:
            return T[i] + T[i + 1]
    return None


def rescue(keys_obj: Iterable[str], keys_act: Iterable[str], names: Dict[str, Any], object_forms: Iterable[str]) -> Dict[str, str]:
    """{ключ: слово, по которому он возвращён в спорные}."""
    out: Dict[str, str] = {}
    forms = set(object_forms)
    for ks, nm in ((keys_obj, names.get('object') or []), (keys_act, names.get('action') or [])):
        for k in ks:
            T = _tok(k)
            hit = next((n for n in nm if _has(T, n)), None)
            if hit:
                out[k] = hit
    for k in keys_obj:
        if k not in out:
            w = split_object(k, forms)
            if w:
                out[k] = w + ' (раздельно)'
    return out
