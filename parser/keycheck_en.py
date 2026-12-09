"""
Keycheck EN v0.1 — проверка ключей на «живость»: подсказывает ли их Google на обычный ввод.

Решения Andrew (09.12.2026, 22:13–22:37):
  • синтетику не собирать: проверить ключи повторным запросом к Google и отделить живое от брака и синтетики;
  • отдельным модулем, чтобы не сломать парсеры (парсеры, генераторы и их эндпоинты не меняются);
  • гео не указывать — задача понять, существует ли запрос вообще, а не где его ищут;
  • редкие ключи («best iphone repair galway») не терять: проверка по лестнице, не одним запросом;
    редкое слово может стоять в конце, в начале и в середине — лестница по всем трём местам.

Калибровка 09.12.2026 (200 ключей, Chrome Andrew, без гео): целый ключ Google сам не возвращает никогда —
только продолжения; ключ без двух последних букв подтвердил 87 из 100 живых и 0 из 100 брака.
«best iphone repair galway» подтвердился на «…galwa»/«…galw» у gws-wiz и на «…gal» у chrome.

Лестница (ladder): по каждому месту (конец → начало → середина) слово в этом месте укорачивается,
курсор ставится сразу за оставшимися буквами:
    оставить L-2, L-1, половину, 1 букву, 0 (слово убрано, курсор на его месте).
Шаги идут раундами: в раунд r каждый ещё не подтверждённый ключ отправляет свой r-й шаг; подтверждённый —
выходит из проверки. Агенты: chrome и firefox (карта), gws-wiz (доп. агент).

Вердикт по ответу Google (сравнение без регистра и лишних пробелов):
    live       — среди подсказок есть сам ключ;
    corrected  — есть ключ в правильном написании (наша поломка слова сида заменена на слово сида:
                 «iphone erpair wexford» → «iphone repair wexford»), сам ключ — нет;
    unconfirmed— ни один шаг лестницы не вернул ни ключ, ни его правильное написание.
«unconfirmed» — не удаление: решение по таким ключам принимает Andrew.

v0.2 (решение Andrew 09.12.2026, 23:10 — «делай модуль на проверку вообще всех ключей»; правило «каждое слово»
из разговора 22:50): один шаг укорачивает одно слово, остальные вписаны целиком — Google достраивает то, что мы
сами напечатали («0 phone repair sh» → «0 phone repair shop»). Поэтому ключ живой, только если КАЖДОЕ его слово,
кроме слов сида (и их форм/поломок), подтверждено отдельно: есть шаг, где это слово укорочено или убрано, а Google
всё равно вернул ключ. Слово, у которого вся его лестница (L-2, L-1, половина, 1, 0) ничего не вернула, —
ключ unconfirmed. Слова ключа проверяются параллельно (по шагу на слово за раунд).
"""

import re
import unicodedata
from dataclasses import dataclass
from typing import Dict, Iterable, List, Optional, Tuple

# KEYCHECK_BUILD = "keycheck_en_0.1"   # ← до 09.12.2026 23:10: ключ живой по первому шагу, вернувшему ключ
KEYCHECK_BUILD = "keycheck_en_0.2"

# похожие буквы кириллицы и греческого → латиница (для правильного написания ключа)
_CONF = str.maketrans({'а': 'a', 'е': 'e', 'о': 'o', 'р': 'p', 'с': 'c', 'х': 'x', 'у': 'y', 'і': 'i', 'ј': 'j',
                       'ѕ': 's', 'ԁ': 'd', 'ο': 'o', 'ρ': 'p', 'α': 'a', 'ν': 'v', 'κ': 'k', 'τ': 't', 'ι': 'i'})
_ZW = r'[​-‏⁠﻿]'


def norm(s: str) -> str:
    return " ".join((s or "").lower().split())


def _plain(tok: str) -> str:
    t = re.sub(_ZW, '', tok).translate(_CONF)
    return ''.join(c for c in unicodedata.normalize('NFKD', t) if not unicodedata.combining(c))


@dataclass
class Step:
    pos: str          # end | start | mid<N>
    word: int         # номер слова в ключе (0…)
    keep: int         # сколько букв слова оставить
    query: str
    cp: int


def ladder(key: str) -> List[Step]:
    """Шаги проверки ключа: конец → начало → середина; в каждом месте — L-2, L-1, половина, 1, 0 букв."""
    words = norm(key).split()
    if not words:
        return []
    order = [len(words) - 1]
    if len(words) > 1:
        order.append(0)
    order += list(range(len(words) - 2, 0, -1))
    steps: List[Step] = []
    seen = set()
    for wi in order:
        w = words[wi]
        L = len(w)
        keeps = []
        for k in (L - 2, L - 1, L // 2, 1, 0):
            if 0 <= k < L and k not in keeps:
                keeps.append(k)
        pos = "end" if wi == len(words) - 1 else ("start" if wi == 0 else f"mid{wi}")
        for k in keeps:
            left = " ".join(words[:wi])
            part = w[:k]
            right = " ".join(words[wi + 1:])
            if k == 0:
                # слово убрано, курсор на его месте: «a b │ d»
                q = (left + " " if left else "") + ("" if not right else (" " + right if left else right))
                cp = len(left) + 1 if left else 0
                if not left:
                    q = " " + right          # «│ b c»: пробел перед хвостом, курсор в начале
                    cp = 0
            else:
                q = (left + " " if left else "") + part + (" " + right if right else "")
                cp = (len(left) + 1 if left else 0) + k
            if wi == len(words) - 1 and k > 0:
                q = (left + " " if left else "") + part
                cp = len(q)
            if (q, cp) in seen:
                continue
            seen.add((q, cp))
            steps.append(Step(pos, wi, k, q, cp))
    return steps


def corrected_forms(key: str, seed: str, variants: Iterable[str]) -> List[str]:
    """Правильное написание ключа: наша поломка слова сида → слово сида; похожие буквы/ударения/невидимые → латиница."""
    k = norm(key)
    out = []
    p = " ".join(_plain(t) for t in k.split())
    if p != k:
        out.append(p)
    for v in variants:
        m = re.search(r'(^|\s)' + re.escape(v) + r'(\s|$)', p)
        if m:
            c = (p[:m.start()] + m.group(1) + seed + m.group(2) + p[m.end():]).strip()
            c = " ".join(c.split())
            if c != k and c not in out:
                out.append(c)
            break
    return out


def seed_variants(seed: str) -> List[str]:
    """Строки наших сломанных вариантов сида (карта упущенных ключей + морф-варианты суффикса), длинные первыми."""
    try:
        from parser.missed_generator_en import MissedGeneratorEN
    except ImportError:                                   # pragma: no cover
        from missed_generator_en import MissedGeneratorEN
    g = MissedGeneratorEN()
    vs = [v for _g, _k, _t, v in g.broken_variants(seed).variants]
    vs += [v for _k, _t, v in g.sfx._morph_seed_variants(seed.split())]
    out = [" ".join(_plain(t) for t in v.split()) for v in dict.fromkeys(vs)]
    return sorted({v for v in out if v != seed}, key=len, reverse=True)


def _lev(a: str, b: str) -> int:
    if abs(len(a) - len(b)) > 2:
        return 3
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        cur = [i]
        for j, cb in enumerate(b, 1):
            cur.append(min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (ca != cb)))
        prev = cur
    return prev[-1]


def seed_tokens(seed: str, variants: Iterable[str]) -> set:
    """Слова сида и их формы/поломки: само слово сида; слово, начинающееся со слова сида (repairs, iphones);
    слово из наших вариантов сида, отличающееся от слова сида не больше чем на 2 правки (erpair, ihpone, phone).
    Обычные слова из поломок по границе (one, air, i, rep) сюда не попадают — их проверяем как остальные."""
    sw = norm(seed).split()
    out = set(sw)
    for v in variants:
        for t in v.split():
            if any(t.startswith(w) or (len(t) >= 3 and _lev(t, w) <= 2) for w in sw):
                out.add(t)
    return out


def word_steps(key: str, stok: set) -> Dict[int, List[Step]]:
    """Шаги лестницы по каждому слову ключа, которое не слово сида: {номер слова: [шаги L-2, L-1, половина, 1, 0]}.
    Слово сида — из stok (в т.ч. через похожие буквы), начинается с длинного слова из stok, или вместе с соседом
    даёт слово из stok (поломка по границе: «i phone», «iph one»)."""
    words = norm(key).split()
    long_ = tuple(x for x in stok if len(x) >= 5)

    def is_seed(i: int) -> bool:
        w = words[i]
        if w in stok or _plain(w) in stok or w.startswith(long_):
            return True
        if i + 1 < len(words) and (w + words[i + 1]) in stok:
            return True
        if i > 0 and (words[i - 1] + w) in stok:
            return True
        return False

    out: Dict[int, List[Step]] = {}
    for st in ladder(key):
        if not is_seed(st.word):
            out.setdefault(st.word, []).append(st)
    return out


def verdict_for(key: str, results: Iterable[str], corrected: List[str]) -> Optional[Tuple[str, str]]:
    """→ ("live", ключ) | ("corrected", правильное написание) | None."""
    rs = {norm(r) for r in results}
    k = norm(key)
    if k in rs:
        return "live", k
    for c in corrected:
        if c in rs:
            return "corrected", c
    return None
