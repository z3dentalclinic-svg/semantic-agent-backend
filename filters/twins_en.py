"""
twins_en.py — сверка двойников: ключи из одних и тех же слов должны лежать в одной корзине.

Зачем. Модели читают каждый ключ отдельно и на одинаковых ключах иногда отвечают по-разному: «iphone repair price» — годный,
«iphone price repair» — спорный; «is it worth getting a battery for solar panels» — годный, «…battery for solar panels» без
артикля — мусор. Человек, который просматривает датасет, такие пары видит первыми, а повторный вопрос модели их не лечит:
ошибка случайная. Зато их видно коду: слова у ключей те же.

Что считается двойниками. Набор слов совпадает после трёх правок: убраны артикли (a, an, the), множественное число приведено к
единственному, снят притяжательный «'s». Порядок слов не важен, но предлог держится за своим словом: «from uk to ireland» и
«from ireland to uk», «panels without battery» и «battery without panels» — разные ключи.

Что делает. Только один шаг и только по решениям моделей (удалённое бесплатными слоями не трогается, отложенное тоже):
    удалённый ключ, у которого есть годный двойник, → спорный;
    спорный, у которого годных двойников втрое больше остальных и не меньше трёх, → годный;
    годный, у которого удалённых и спорных двойников втрое больше и не меньше трёх, → спорный.
Прямо из мусора в годные и обратно ключ не попадает. Списков слов нет, кроме артиклей и предлогов языка. Моделей нет, цена — ноль.

Версия twins_en_0.1 (23.12.2026, 04:50) — первая сборка.
В цепочку сервиса НЕ подключён.
"""
import collections
import re
from typing import Any, Dict, Iterable, List, Optional, Tuple

TWINS_EN_BUILD = "twins_en_0.1"

ARTICLES = frozenset(('a', 'an', 'the'))
# предлоги и отрицания английского языка: значимо, перед каким словом они стоят
BOUND = frozenset(('from', 'to', 'into', 'onto', 'in', 'on', 'at', 'for', 'of', 'with', 'without', 'by', 'before', 'after', 'during', 'than', 'vs', 'versus',
                   'instead', 'not', 'no', 'over', 'under', 'between', 'through', 'near', 'if', 'or', 'and', 'can\'t', 'cannot', 'don\'t'))
FREE = frozenset(('of',))             # «price of iphone repair» = «iphone repair price»; «of» в начале ключа — обломок, он значим
MAJORITY = 3                          # во сколько раз двойников с другим решением должно быть больше (и не меньше стольких штук)


def norm(token: str) -> str:
    """Слово для сравнения: без притяжательного 's и без множественного числа."""
    t = re.sub(r"['’]s$", '', token.lower()).strip("'’.,?!()\"")
    if len(t) > 4 and t.endswith('ies'):
        return t[:-3] + 'y'
    if len(t) > 3 and t.endswith('s') and not t.endswith(('ss', 'us', 'is')):
        return t[:-1]
    return t


def signature(key: str) -> Tuple[str, ...]:
    """Набор слов ключа, где предлог склеен со следующим словом. Одинаковая подпись — двойники."""
    out: List[str] = []
    held = ''
    for raw in key.split():
        t = norm(raw)
        if not t or t in ARTICLES:
            continue
        if t in BOUND:
            if t in FREE and out:
                continue
            held += t + '_'
            continue
        out.append(held + t)
        held = ''
    if held:
        out.append(held)
    return tuple(sorted(out))


def check_twins(label: Dict[str, str], judged: Iterable[str], majority: int = MAJORITY) -> Dict[str, Dict[str, Any]]:
    """label — {ключ: 'V' | 'G' | 'T' | 'S'}; judged — ключи, о которых решала модель. Возвращает {ключ: {"to": 'V' | 'G', "twin": пример}}."""
    judged = set(judged)
    groups: Dict[Tuple[str, ...], List[str]] = collections.defaultdict(list)
    for k, v in label.items():
        if k in judged and v in ('V', 'G', 'T'):
            groups[signature(k)].append(k)
    moved: Dict[str, Dict[str, Any]] = {}
    for sig, ks in groups.items():
        if len(ks) < 2 or len({label[k] for k in ks}) < 2:
            continue
        good = sorted(k for k in ks if label[k] == 'V')
        rest = sorted(k for k in ks if label[k] != 'V')
        if not good:
            continue                                    # спорные рядом с мусором: годного двойника нет — оставить как есть
        many_good = len(good) >= majority and len(good) >= majority * len(rest)
        many_rest = len(rest) >= majority and len(rest) >= majority * len(good)
        for k in rest:
            if label[k] == 'T' and not many_rest:
                moved[k] = {'to': 'G', 'twin': good[0]}
            elif label[k] == 'G' and many_good:
                moved[k] = {'to': 'V', 'twin': good[0]}
        if many_rest:
            for k in good:
                moved[k] = {'to': 'G', 'twin': rest[0]}
    return moved
