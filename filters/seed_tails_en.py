"""
seed_tails_en.py — вторая часть справки о сиде: слова, которые реально встретились в собранных запросах.

Первая справка (make_seed_card в l2_5_filter_en.py) пишется до сбора, поэтому её строки — общие категории: «вакансии»,
«другие устройства». Проверяющие модели (судья L2.5 и L3) прикладывают их к каждому ключу заново и на границе решают
то так, то этак: «women's runners dunnes» оставляли, «women's runners» удаляли; насос в сушилке удаляли, насос в
электромобиле оставляли; «debit card» при сиде «no deposit» удаляли, хотя Andrew считает такие ключи годными.

Здесь сильная модель один раз на сид смотрит на сами слова: код собирает слова и устойчивые сочетания, которые стоят в
запросах рядом с сидом, с числом запросов, а модель раскладывает их:
    names   — другие названия того же объекта, действия или места сида (runners, trainers при «running shoes»; northern
              ireland при «from uk»);
    instead — что люди ставят на место уточнения сида, а нужно им то же (debit card вместо «no deposit»).
Найденное дописывается в строку справки «То же самое» и в строку уточнений L3 — инструкции судьи и L3 не меняются.
Списков слов в коде нет: всё берётся из сбора, решает модель, код проверяет, что слово есть в списке.

Версия tails_en_0.1 (23.12.2026, 01:55) — была ещё строка «Другое» (слова, с которыми запрос другой). Проба на двух
    сидах: сушилки у насоса судья и так ловит по самой справке, а у кроссовок слова walking и gym утянули в мусор ~110
    годных ключей вида «best walking and running shoes for women».
Версия tails_en_0.2 (23.12.2026, 02:10) — строки «Другое» нет; в «Другие названия» входит и место сида; сочетания могут
    начинаться с отрицания (no credit card, without credit card); другое название с тем же корнем, что уточнение
    (runners при «running»), идёт и в строку уточнений.
В цепочку сервиса НЕ подключён.
"""
import collections
import logging
import os
import re
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

logger = logging.getLogger(__name__)

# TAILS_EN_BUILD = "tails_en_0.1"   # со строкой «Другое»
TAILS_EN_BUILD = "tails_en_0.2"

MAX_TERMS = 320              # сколько слов и сочетаний показать модели
MIN_DF = 3                   # слово или сочетание встретилось не меньше чем в стольких запросах
MIN_SHARE = 0.0006           # …и не реже такой доли живых ключей (на iPhone 25 тысяч ключей — от 15)
STICKY = 0.5                 # сочетание берём целиком, если на него приходится половина запросов с его редким словом
COVERED = 0.8                # отдельное слово не показываем, если почти всегда стоит внутри взятого сочетания
MAX_OUT_NAMES, MAX_OUT_OTHER = 14, 60

_RX_TOK = re.compile(r"[a-z0-9][a-z0-9'’&+\-]*")


def _tok(key: str) -> List[str]:
    return [t.strip("'’-&+") for t in _RX_TOK.findall((key or '').lower().replace('’', "'"))]


def tail_terms(keys: Iterable[str], seed_forms: Set[str], function_words: Set[str],
               is_place: Optional[Callable[[str], bool]] = None, max_terms: int = MAX_TERMS,
               negations: Iterable[str] = ()) -> List[Tuple[str, int]]:
    """Слова и устойчивые сочетания (2–3 слова) из запросов, кроме слов сида, служебных, чисел и мест.
    Сочетание может начинаться с отрицания (negations): «no credit card» и «credit card» — разные вещи.
    → [(слово или сочетание, сколько запросов)], по убыванию числа запросов."""
    keys = [k for k in keys if k]
    need = max(MIN_DF, int(round(MIN_SHARE * len(keys))))
    df: collections.Counter = collections.Counter()
    neg = set(negations)
    rows = []
    for k in keys:
        T = _tok(k)
        kind = ['s' if t in seed_forms else 'f' if (t in function_words or len(t) < 2) else 'n' if re.search(r'\d', t) else 'w' for t in T]
        grams = set()
        for i in range(len(T)):
            if kind[i] != 'w':
                continue
            grams.add((T[i],))
            for n in (2, 3):
                seg, kk = T[i:i + n], kind[i:i + n]
                if len(seg) == n and kk[-1] == 'w' and all(x in 'wf' for x in kk):
                    grams.add(tuple(seg))
            if i and T[i - 1] in neg:                       # 0.2: «no credit card», «without excess»
                for n in (1, 2):
                    if len(T[i:i + n]) == n and all(x == 'w' for x in kind[i:i + n]):
                        grams.add(tuple(T[i - 1:i + n]))
        rows.append(grams)
        df.update(grams)
    content = lambda g: [w for w in g if w not in function_words]
    phrases = {g for g, n in df.items() if len(g) > 1 and n >= need and g[0] not in neg and len(set(content(g))) > 1
               and n >= STICKY * min(df[(w,)] for w in content(g))}
    phrases |= {g for g, n in df.items() if len(g) > 1 and n >= need and g[0] in neg                    # 0.2
                and (len(g) > 2 or not any(g == o[:2] and df[o] >= COVERED * n for o in df if len(o) > 2 and o[0] == g[0]))}
    # длинное сочетание вместо короткого, если короткое почти всегда внутри него
    for g in sorted(phrases, key=len, reverse=True):
        for m in range(2, len(g)):
            for i in range(len(g) - m + 1):
                sub = g[i:i + m]
                if sub in phrases and df[g] >= COVERED * df[sub]:
                    phrases.discard(sub)
    inside: collections.Counter = collections.Counter()
    for grams in rows:
        cov = {w for g in grams if g in phrases for w in g}
        inside.update(w for w in cov if (w,) in grams)
    out = []
    for g, n in df.items():
        if n < need:
            continue
        if len(g) > 1:
            if g not in phrases:
                continue
        elif inside[g[0]] >= COVERED * n:
            continue
        text = ' '.join(g)
        if is_place is not None and is_place(text):
            continue
        out.append((text, n))
    out.sort(key=lambda x: (-x[1], x[0]))
    return out[:max_terms]


# Текст 0.1 (со строкой «Другое») — в бекапе backups/04_tails_en_0.1 и в истории ветки (коммит 0815a80).
SYSTEM_TAILS_RU = """Мы чистим список подсказок Google, собранных по исходной фразе SEED. Ниже — справка о SEED и слова, которые встретились в собранных запросах рядом с ним; число — сколько запросов с этим словом.

Проверяющая модель должна узнавать запросы, в которых человек ищет то же самое, но назвал это другими словами. Выбери такие слова из списка. Ответ — ровно такие строки, без вступлений и пояснений:
Другие названия: <слова списка, которыми люди называют тот же объект или то же действие, что в SEED, в том числе в других странах; если в SEED есть место — ещё другие его названия и его части>
{instead}Бери слова только из списка, точно как в нём, через запятую. Не выписывай слова, которые просто уточняют запрос: цену, фирму, вид, характеристику, назначение. Сомневаешься — не выписывай. Нечего выписать — напиши «нет»."""
# INSTEAD_LINE = "Вместо «{q}»: <слова списка, которые люди ставят на место «{q}», когда им нужно то же самое, что в SEED>\n"   (первая проба 0.2: модель пропустила «debit card»)
INSTEAD_LINE = ("Вместо «{q}»: <слова списка, которые люди ставят на место «{q}», когда им нужно то же самое, что в SEED: условие часто "
                "называют с другой стороны — через причину, следствие или способ его выполнить>\n")
# Что сам Google ставит на место уточнения, когда мы набираем сид целиком (данные парсинга, l15_en_0.9): модель видит долю.
# Решение Andrew 23.12.2026: «car hire debit card» при «no deposit» — годный (тот же человек без кредитной карты).
GOOGLE_LINE = "Google сам возвращает на место «{q}» (доля наших запросов с целым SEED): {items}. По каждому реши, подходит ли такой запрос тому же человеку."
GOOGLE_MIN_SHARE = 0.10


def _fmt(terms: Sequence[Tuple[str, int]]) -> str:
    return ', '.join(f"{t} {n}" for t, n in terms)


def build_request(seed: str, terms: Sequence[Tuple[str, int]], card_lines: Sequence[str], qualifiers: Sequence[str],
                  terms_without: Optional[Dict[str, Sequence[Tuple[str, int]]]] = None,
                  google: Optional[Dict[str, Sequence[Tuple[str, float]]]] = None) -> Tuple[str, str]:
    """(инструкция, сообщение) для сильной модели."""
    quals = [q for q in qualifiers if q]
    system = SYSTEM_TAILS_RU.format(instead=''.join(INSTEAD_LINE.format(q=q) for q in quals))
    parts = [f'SEED: "{seed}"', 'Справка о SEED:', *card_lines, '', 'Слова из запросов:', _fmt(terms)]
    for q in quals:
        tw = (terms_without or {}).get(q)
        if tw:
            parts += ['', f'Из них в запросах, где нет «{q}»:', _fmt(tw)]
        gg = (google or {}).get(q)
        if gg:
            parts.append(GOOGLE_LINE.format(q=q, items=', '.join(f"{t} — {sh:.0%}" for t, sh in gg)))
    return system, '\n'.join(parts)


def parse_reply(text: str, allowed: Iterable[str], qualifiers: Sequence[str]) -> Dict[str, Any]:
    """Строки ответа → {names, instead: {уточнение: […]}, other, dropped}. Слово не из списка отбрасывается."""
    ok = {' '.join(_tok(a)): a for a in allowed}
    res: Dict[str, Any] = {'names': [], 'instead': {q: [] for q in qualifiers}, 'other': [], 'dropped': []}
    for ln in (text or '').splitlines():
        ln = ln.strip().lstrip('—-• ').strip()
        if ':' not in ln:
            continue
        head, body = ln.split(':', 1)
        h = head.lower()
        if h.startswith('другие названия'):
            dst, cap = res['names'], MAX_OUT_NAMES
        elif h.startswith('другое'):
            dst, cap = res['other'], MAX_OUT_OTHER
        elif h.startswith('вместо'):
            q = next((q for q in qualifiers if ' '.join(_tok(q)) == ' '.join(_tok(h[len('вместо'):]))), None)
            if q is None:
                continue
            dst, cap = res['instead'][q], MAX_OUT_NAMES
        else:
            continue
        body = body.strip().rstrip('.')
        if body.lower().startswith('нет') and len(body) <= 6:
            continue
        for item in re.split(r'[,;]', body):
            t = ' '.join(_tok(re.sub(r'\s\d+$', '', item.strip())))
            if not t:
                continue
            if t in ok:
                if ok[t] not in dst and len(dst) < cap:
                    dst.append(ok[t])
            else:
                res['dropped'].append(t)
    both = set(res['names']) & set(res['other'])               # слово сразу в двух строках — модель не уверена, не берём
    for t in both:
        res['names'].remove(t)
        res['other'].remove(t)
    for q in res['instead']:
        res['instead'][q] = [t for t in res['instead'][q] if t not in res['other']]
    return res


def make_tail_card(seed: str, terms: Sequence[Tuple[str, int]], card_lines: Sequence[str], qualifiers: Sequence[str],
                   call: Callable[..., Tuple[str, Dict[str, Any]]], prices: Tuple[float, float], model: str, effort: str = 'low',
                   terms_without: Optional[Dict[str, Sequence[Tuple[str, int]]]] = None, timeout: int = 90,
                   api_key: Optional[str] = None, google: Optional[Dict[str, Sequence[Tuple[str, float]]]] = None) -> Dict[str, Any]:
    """Один вызов сильной модели. call — _call_openai из l2_5_filter_en. Исключений не бросает."""
    out: Dict[str, Any] = {'build': TAILS_EN_BUILD, 'seed': seed, 'ok': False, 'model': model, 'terms': len(terms), 'names': [], 'instead': {}, 'other': [],
                           'dropped': [], 'cost_usd': 0.0, 'sec': 0.0, 'error': '', 'reply': ''}
    key = (api_key or os.environ.get('OPENAI_API_KEY', '')).strip()
    if not key:
        out['error'] = 'no_api_key'
        return out
    if not terms:
        out['ok'] = True
        return out
    system, user = build_request(seed, terms, card_lines, qualifiers, terms_without, google)
    t0 = time.time()
    try:
        text, diag = call(key, system, user, timeout, effort, model)
    except Exception as e:  # noqa: BLE001
        out['error'], out['sec'] = str(e)[:200], round(time.time() - t0, 1)
        return out
    out.update(parse_reply(text, [t for t, _n in terms], qualifiers))
    out['reply'], out['sec'] = text, round(time.time() - t0, 1)
    out['cost_usd'] = round(int(diag.get('prompt_tokens') or 0) / 1e6 * prices[0]
                            + (int(diag.get('output_tokens') or 0) + int(diag.get('thinking_tokens') or 0)) / 1e6 * prices[1], 6)
    out['ok'] = True
    return out


def extend_lines(card_lines: Sequence[str], tails: Optional[Dict[str, Any]]) -> List[str]:
    """Три строки справки, в «То же самое» и «Другое» дописаны слова из сбора."""
    lines = list(card_lines)
    if not tails or not tails.get('ok'):
        return lines
    tails = {k: v for k, v in tails.items() if k != 'other'}     # 0.2: слова «Другое» в справку не идут
    out = []
    for ln in lines:
        low = ln.lower()
        if low.startswith('то же самое') and tails.get('names'):
            ln = ln.rstrip(' .') + '; другие названия того же: ' + ', '.join(tails['names'])
        elif low.startswith('другое') and tails.get('other'):
            ln = ln.rstrip(' .') + '; запросы со словами: ' + ', '.join(tails['other'])
        out.append(ln)
    return out


def extend_replacements(repl: Optional[Dict[str, Iterable[str]]], tails: Optional[Dict[str, Any]],
                        same_word: Optional[Callable[[str, str], bool]] = None) -> Dict[str, List[str]]:
    """Подтверждённые замены уточнений (L1.5) + то, что модель отнесла к строке «Вместо …», + другие названия с тем же
    корнем, что уточнение (0.2: runners при «running»); same_word(a, b) — одно ли это слово в разных формах."""
    out = {q: list(v) for q, v in (repl or {}).items()}
    if same_word is not None:
        for q in ((tails or {}).get('instead') or {}):
            for t in (tails or {}).get('names') or []:
                if any(same_word(a, b) for a in _tok(q) for b in _tok(t) if len(a) > 3) and t not in out.setdefault(q, []):
                    out[q].append(t)
    for q, v in ((tails or {}).get('instead') or {}).items():
        have = out.setdefault(q, [])
        for t in v:
            if t not in have and not any(t in h for h in have):
                have.append(t)
    return {q: v for q, v in out.items() if v}
