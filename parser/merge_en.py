"""
merge_en.py — одинаковые ли это ключи: общая форма записи для сверки парсера и планировщика Google (Andrew, 23.12.2026).

Планировщик и подсказки пишут один и тот же запрос по-разному: women's / womens / women s, can't / cant / can t, iphone & ipad / iphone and
ipad, wi-fi / wi fi. canon() приводит запись к одному виду только для сравнения; сам ключ не меняется.
"""
import re

MERGE_EN_BUILD = 'merge_en_0.1'

_POSS = re.compile(r"\b(women|men|girl|boy|kid|lady|child|children|mother|father|baby|man|woman|people|it|what|how|who|where|there|that|he|she|let|today|doctor|driver) s\b")
_NOT = re.compile(r"\b(can|don|doesn|won|isn|aren|shouldn|couldn|didn|haven|hasn|wasn|weren|wouldn|ain) t\b")
_VERB = re.compile(r"\b(you|we|they|i) (re|ve|ll|d|m)\b")


def canon(k: str) -> str:
    k = ' '.join(str(k).lower().replace('’', "'").replace('`', "'").replace('‘', "'").split())
    k = k.replace("'", '').replace('&', ' and ')
    k = re.sub(r"(?<=\d)[.,](?=\d)", '·', k)                # 3.5 ton, 1,000
    k = re.sub(r"[^\w·+#€$£%]+", ' ', k).replace('·', '.').replace('_', ' ')
    k = _VERB.sub(r'\1\2', _NOT.sub(r'\1t', _POSS.sub(r'\1s', k)))
    return ' '.join(k.split())
