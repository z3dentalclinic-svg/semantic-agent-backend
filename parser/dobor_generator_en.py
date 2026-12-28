"""
Dobor Generator EN v0.1 — карта добора: виды запросов, которых нет в картах суффикса, префикса, инфикса и упущенных.

Решения Andrew:
  • 28.12.2026, 03:20–03:22: ночной пробный добор на 13 сидах (parser/dobor_probe_en.py) — 27 видов запросов, 54 259 запросов.
  • 28.12.2026, 22:53: сокращать связки так, чтобы не терять ключи с частотой — они ценнее ключей без частоты.
  • 28.12.2026, 23:19: «да» — собрать карту добора из 13 видов запросов, без «буква и цифра перед сидом».

Откуда состав (файл «Оптимизация добора 13 сидов.xlsx», 28.12.2026): чистых ключей добора 1 527, с частотой по планировщику Google 364.
13 видов этой карты — 26 186 запросов на 13 сидах (48% пробного добора) — находят 360 из 364 ключей с частотой и 1 494 из 1 527 чистых.
Отбор шёл видами запросов целиком, без выбора отдельных слов внутри вида: отбор по словам на новом сиде теряет около трети ключей с частотой.

Что в карте (S — сид, L — буква a–z, D — цифра 0–9, OP / W — слово, X — буква другого алфавита, | — курсор, ␣ — пробел в конце):
  тип        вид запроса                                              запросов на сид (если слов карты в сиде нет)
  DB_AMP     «L| & co S»                                              26        названия фирм
  DB_LD      «S L D|», «S LD|», «S DL|»                               780       буква и цифра после сида
  DB_CONN    «S OP L|»: 13 предлогов карты префикса + and, or, vs     416       слово-связка и буква после сида
  DB_QAUX    «S OP *|», «OP L| S»: when, who, can, does, do, is,      9 + 234   вопросительные и вспомогательные слова
             are, should, will
  DB_SVC     «S W *|», «W *| S»: 44 служебных слова карты инфикса     37 + 44   («S can *» и ещё 6 таких запросов уже есть в DB_QAUX)
  DB_TRAIL   «S OP L␣|» (те же 16 слов), «S OP␣|» (28 слов карт)       416 + 28  пробел в конце — местные подсказки
  DB_CUR     «|S L»                                                   26        буква после сида, курсор в начале строки
  DB_ALPHA   «S X|»: 20 букв других алфавитов                         20
  всего 2 036 запросов на сид; слово, которое уже есть в сиде, пропускается (правило карт), и запросов становится меньше.

Что из пробного добора в карту НЕ вошло (на 13 сидах):
  «L D| S», «LD| S», «DL| S»            10 140 запросов — убраны решением Andrew 28.12.2026, 23:19;
  «слово LD| слово» внутри сида         11 700 запросов — дороже блока «перед сидом», а ключи с частотой у него те же;
      без этих двух блоков карта теряет 4 ключа с частотой 20–40 в месяц (2 приносил только блок «перед сидом», 2 — оба блока);
  блоки карты суффикса для сидов 6+     4 805 запросов, ключей с частотой нет;
  «S L», курсор внутри сида; «X| S»; «OP *| S»   — их ключи с частотой приносят виды, которые в карте есть.

Запросы и позиции курсора — ровно те же, что строил пробный добор (plan() в parser/dobor_probe_en.py) для этих 13 видов;
сверено на 13 сидах 28.12.2026 (списки совпали запрос в запрос). Списки слов берутся из карт префикса и инфикса — здесь не дублируются.
Около 0,6% запросов карты (в основном «S OP␣») совпадают с запросами карт четырёх парсеров — оставлены как в пробном доборе.

Поля запроса — как у карты упущенных (MissedQueryEN), чтобы карту мог отправлять тот же механизм, что и пробный добор
(MissedParserEN с подменённой картой):
  suffix_type   тип из таблицы выше
  variant       структура без значения перебора: «conn:for», «ld:S_L_D», «qaux_star:when», «cur0» …
  suffix_val    значение перебора: буква, буква + цифра или пусто (у запросов со звёздочкой и «S OP␣» перебора нет)
  suffix_label  «структура|значение» (без перебора — просто структура); внутри карты не повторяется
  cp_override   позиция курсора — задана у каждого запроса
  cp_tag        метка курсора: после сида — по правилам суффиксного парсера, перед сидом — по правилам префиксного
  agents        только chrome — пробный добор шёл одним агентом
Этот файл — только карта. К парсеру, эндпоинтам и сервису он не подключён; существующие карты не меняются.
"""

from collections import Counter
from typing import Dict, List, Set, Tuple

from parser.infix_generator_en import SERVICE_EN
from parser.missed_generator_en import MissedQueryEN, SeedAnalysis, cp_tag_pfx, cp_tag_sfx
from parser.prefix_generator_en import INTENTS_EN, PREPS_EN, QUESTIONS_EN

GENERATOR_BUILD = "dobor_en_0.1"

ABC = "abcdefghijklmnopqrstuvwxyz"
DIG = "0123456789"
CONN_EN = [w for w, _ in PREPS_EN] + ["and", "or", "vs"]                              # 16 слов-связок
QAUX_EN = ["when", "who", "can", "does", "do", "is", "are", "should", "will"]         # 9 вопросительных и вспомогательных
SVC_EN = [w for w, _ in SERVICE_EN]                                                   # 44 служебных слова карты инфикса
OPER_EN = [w for ops in (PREPS_EN, QUESTIONS_EN, INTENTS_EN) for w, _ in ops]         # 28 слов-операторов карт
ALPHA_EN = list("áéíóúàèäöüñçßøåæêôłš")                                               # 20 букв других алфавитов

DOBOR_TYPES = ("DB_AMP", "DB_LD", "DB_CONN", "DB_QAUX", "DB_SVC", "DB_TRAIL", "DB_CUR", "DB_ALPHA")


class DoborSeedError(ValueError):
    """Пустой сид — карту строить не из чего."""


def _tag(word: str) -> str:
    """Слово в имени структуры: «how much» → «how_much»."""
    return word.replace(" ", "_")


class DoborGeneratorEN:

    def __init__(self, lang: str = "en"):
        self.lang = lang

    def analyze_seed(self, seed: str) -> SeedAnalysis:
        s = " ".join(seed.lower().split())
        words = s.split()
        return SeedAnalysis(seed=s, words=words, word_count=len(words))

    # ── карта ────────────────────────────────────────────────────────────

    def generate(self, seed: str, **_ignored) -> Tuple[SeedAnalysis, List[MissedQueryEN]]:
        """
        → (анализ, запросы). Флаги парсера (include_letters, include_morph …) карте не нужны и игнорируются.
        Одинаковые запросы (строка + курсор) не повторяются: остаётся первый по порядку блоков.
        """
        a = self.analyze_seed(seed)
        s = a.seed
        if not s:
            raise DoborSeedError("пустой сид")
        n = len(s)
        out: List[MissedQueryEN] = []
        seen: Set[tuple] = set()

        def in_seed(word: str) -> bool:
            return f" {word} " in f" {s} "

        def add(stype: str, structure: str, value: str, query: str, cp: int, side: str):
            key = (query, cp)
            if key in seen:
                return
            seen.add(key)
            tagf = cp_tag_sfx if side == "sfx" else cp_tag_pfx
            out.append(MissedQueryEN(
                query=query, suffix_val=value, suffix_label=f"{structure}|{value}" if value else structure,
                suffix_type=stype, priority=1, markers=["dobor", stype], cp_override=cp, variant=structure,
                is_new_research=True, agents=("chrome",), seed_variant="", morph_kind="dobor",
                side=side, break_group="", variant_text=s, cp_tag=tagf(query, cp, s)))

        # DB_AMP — названия фирм: «L| & co S»
        for c in ABC:
            add("DB_AMP", "amp_co", c, f"{c} & co {s}", 1, "pfx")

        # DB_LD — буква и цифра после сида: «S L D|», «S LD|», «S DL|»
        for c in ABC:
            for d in DIG:
                add("DB_LD", "ld:S_L_D", c + d, f"{s} {c} {d}", n + 4, "sfx")
                add("DB_LD", "ld:S_LD", c + d, f"{s} {c}{d}", n + 3, "sfx")
                add("DB_LD", "ld:S_DL", d + c, f"{s} {d}{c}", n + 3, "sfx")

        # DB_CONN — слово-связка и буква после сида: «S OP L|»
        for op in CONN_EN:
            if in_seed(op):
                continue
            for c in ABC:
                add("DB_CONN", f"conn:{_tag(op)}", c, f"{s} {op} {c}", n + len(op) + 3, "sfx")

        # DB_QAUX — вопросительные и вспомогательные слова: «S OP *|», «OP L| S»
        for op in QAUX_EN:
            if in_seed(op):
                continue
            add("DB_QAUX", f"qaux_star:{_tag(op)}", "", f"{s} {op} *", n + len(op) + 3, "sfx")
            for c in ABC:
                add("DB_QAUX", f"qaux_L:{_tag(op)}", c, f"{op} {c} {s}", len(op) + 2, "pfx")

        # DB_SVC — служебные слова со звёздочкой: «S W *|», «W *| S»
        for w in SVC_EN:
            if in_seed(w):
                continue
            add("DB_SVC", f"svc_star:{_tag(w)}", "", f"{s} {w} *", n + len(w) + 3, "sfx")
            add("DB_SVC", f"svc_star_pfx:{_tag(w)}", "", f"{w} * {s}", len(w) + 2, "pfx")

        # DB_TRAIL — пробел в конце запроса: «S OP L␣|», «S OP␣|»
        for op in CONN_EN:
            if in_seed(op):
                continue
            for c in ABC:
                add("DB_TRAIL", f"trail_L:{_tag(op)}", c, f"{s} {op} {c} ", n + len(op) + 4, "sfx")
        for op in OPER_EN:
            if in_seed(op):
                continue
            add("DB_TRAIL", f"trail:{_tag(op)}", "", f"{s} {op} ", n + len(op) + 2, "sfx")

        # DB_CUR — буква после сида, курсор в начале строки: «|S L»
        for c in ABC:
            add("DB_CUR", "cur0", c, f"{s} {c}", 0, "sfx")

        # DB_ALPHA — буквы других алфавитов после сида: «S X|»
        for x in ALPHA_EN:
            add("DB_ALPHA", "alpha", x, f"{s} {x}", n + 2, "sfx")

        return a, out

    # блоки «человеческая сессия» и мобильный в этой карте не строятся
    def human_session_queries(self, seed: str, *args, **kwargs) -> list:
        return []

    def mobile_block_queries(self, seed: str, *args, **kwargs) -> list:
        return []

    def summary(self, analysis: SeedAnalysis, queries: List[MissedQueryEN]) -> Dict:
        by_type = Counter(q.suffix_type for q in queries)
        by_structure = Counter((q.variant or "").split(":", 1)[0] for q in queries)
        return {
            "seed": analysis.seed, "build": GENERATOR_BUILD, "word_count": analysis.word_count,
            "l_level": analysis.l_level, "total_generated": len(queries), "active": len(queries),
            "blocked": 0, "by_type": dict(by_type), "by_form": dict(by_structure), "blocked_details": [],
        }
