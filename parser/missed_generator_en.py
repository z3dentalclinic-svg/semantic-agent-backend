"""
Missed Generator EN v0.1 — карта упущенных ключей суффикса и префикса: сломанные варианты сида,
которых не было в картах суффикса и префикса, через их базовые наборы.

Решения Andrew:
  • 08.12.2026: блок поломок слова в инфиксе по замыслу — недостающий кусок карт суффикса и префикса:
    сломанные варианты, которых не было в суффиксе и префиксе, должны проходить через карту суффикса
    (и префикса), а не только как сломанный сид без букв. Инфикс догоняется до конца; для пропущенных
    вариантов (сломанный сид + полный буквенный перебор после и перед ним) — отдельный парсер.
  • 09.12.2026, 07:02: «сделай отдельно парсер и генератор упущенных ключевых слов по префиксу и суффиксу».

Что строится (исходные генераторы только читаются, ничего в них не меняется):
  1. Сломанные варианты сида — те же, что в блоке поломок инфикса (infix_generator_en):
       word_breakages   каждое латинское слово от 3 букв, не предлог и не вопросительное: границы слова,
                        обрыв, опечатки, формы слова, символы (группы bound / trunc / typo / form / symbol);
       model_breakages  слово с цифрой (s21, et-2850): пробел и дефис на стыке буквы и цифры, снятие и
                        замена своего дефиса (группа model);
       границы между словами сида: слитно, дефис, плюс, подчёркивание (группа bound, тег {kind}_b{N}).
     Одна поломка на вариант. Тег варианта — как в инфиксе: {kind}_w{номер слова} / {kind}_b{номер границы}.
  2. Из них убираются варианты, которые уже шли через базовый набор суффикса: сломанные варианты
     suffix_generator_en._morph_seed_variants (brute / sep / stem_cut / typo / lat2cyr) — по строке варианта.
     Совпадение с исходным сидом и повторы строки тоже убираются (остаётся первый по порядку).
     В префиксе сломанные варианты отключены (PMORPH v0.2, решение Andrew 06.12.2026) — набор вариантов
     для префикса тот же, что для суффикса; варианты brute / sep / … в префикс здесь не добавляются.
  3. Каждый оставшийся вариант v:
       суффиксная сторона  SuffixGeneratorEN._build_base_set(v)  — буквы (22 структуры × 26), wildcard
                           × v1/v2/v3, цифры: 646 запросов на вариант. Типы MS_E, MS_A, MS_num.
       префиксная сторона  PrefixGeneratorEN._base_set(v)        — буквы, wildcard, цифры: 760 запросов на
                           вариант. Типы MP_E, MP_A, MP_num.
     Запросы и курсор — ровно как в исходных базовых наборах (строку и cp строят их функции).
  4. Лейбл: "{тег варианта}|sfx|{лейбл базового набора}" или "…|pfx|…". Метка курсора (cp_tag) считается
     здесь же, относительно строки варианта: суффиксная сторона — по правилам суффиксного парсера,
     префиксная — по правилам префиксного (функции скопированы ниже, исходники не импортируются).
  5. Агенты: у базовых наборов — chrome и firefox; доп. агенты парсера (safari, chrome-omni, gws-wiz,
     chrome-phone) получают всю карту, как в суффиксе и префиксе.
  6. Одинаковые запросы (строка, cp, агенты, client, параметры) не повторяются.
"""

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

try:
    from parser.suffix_generator_en import SuffixGeneratorEN
    from parser.prefix_generator_en import PrefixGeneratorEN, LETTER_SWEEP_EN
    from parser.infix_generator_en import word_breakages, model_breakages, _breakable, BOUNDARY_KINDS_EN
except ImportError:
    from suffix_generator_en import SuffixGeneratorEN
    from prefix_generator_en import PrefixGeneratorEN, LETTER_SWEEP_EN
    from infix_generator_en import word_breakages, model_breakages, _breakable, BOUNDARY_KINDS_EN

GENERATOR_BUILD = "missed_en_0.1"

# тип запроса базового набора → тип в этой карте
SFX_TYPES = {"M_E": "MS_E", "M_A": "MS_A", "M_num": "MS_num"}
PFX_TYPES = {"PM_E": "MP_E", "PM_A": "MP_A", "PM_num": "MP_num"}


class MissedSeedError(ValueError):
    """У сида нет ни одного сломанного варианта, которого не было в картах суффикса и префикса."""


@dataclass
class SeedAnalysis:
    seed: str
    words: List[str]
    word_count: int
    l_level: str = ""
    variants: List[Tuple[str, str, str, str]] = field(default_factory=list)   # (группа, kind, тег, строка)
    skipped: Dict[str, int] = field(default_factory=dict)                    # почему вариант не взят


@dataclass
class MissedQueryEN:
    """Поля и имена — как у SuffixQuery / PrefixQuery (нужны парсеру и анализу без переделки)."""
    query: str
    suffix_val: str
    suffix_label: str
    suffix_type: str                   # MS_E, MS_A, MS_num, MP_E, MP_A, MP_num
    priority: int
    markers: List[str]
    blocked_by: Optional[str] = None
    cp_override: Optional[int] = None  # -1 = cp не отправляется
    variant: Optional[str] = None      # имя структуры / формы базового набора
    is_new_research: bool = True
    agents: tuple = ("chrome", "firefox")
    seed_variant: str = ""             # тег сломанного варианта: sp_mid_w1, merge_b1 …
    morph_kind: str = ""               # kind поломки: sp_mid, cut1, key_first, merge …
    client_override: Optional[str] = None
    extra_params: Optional[dict] = None
    side: str = ""                     # sfx — перебор после варианта, pfx — перед ним
    break_group: str = ""              # bound / trunc / typo / form / symbol / model
    variant_text: str = ""             # строка сломанного варианта
    cp_tag: str = ""                   # метка курсора относительно варианта


# ── метки курсора: копии функций суффиксного и префиксного парсеров ──────

def cp_tag_sfx(query: str, cp: Optional[int], seed_lower: str) -> str:
    """Копия suffix_parser_en._cp_tag (сборка suffix_parser_en_0.12)."""
    if cp is None:
        return "end"
    if cp == -1:
        return "nocp"
    if cp == 0:
        return "start"
    if cp == len(query):
        return "end"
    idx = query.find(seed_lower) if seed_lower else -1
    if idx >= 0:
        rel = cp - idx
        if 0 < rel < len(seed_lower):
            parts = seed_lower.split()
            w1 = len(parts[0]) if parts else 0
            if rel == w1:
                return "w1_end"
            if rel == w1 + 1:
                return "w1_sp"
            return f"seed+{rel}"
    return f"end-{len(query) - cp}"


def cp_tag_pfx(query: str, cp: Optional[int], seed_lower: str) -> str:
    """Копия prefix_parser_en._cp_tag (сборка prefix_parser_en_0.1)."""
    if cp is None:
        return "end"
    if cp == -1:
        return "nocp"
    if cp == 0:
        return "start"
    if cp == len(query):
        return "end"
    idx = query.rfind(seed_lower) if seed_lower else -1
    if idx < 0:
        return f"start+{cp}"
    rel = cp - idx
    if rel < 0:
        return f"start+{cp}"
    if rel == 0:
        return "seed_start"
    if rel < len(seed_lower):
        parts = seed_lower.split()
        w1 = len(parts[0]) if parts else 0
        if rel == w1:
            return "w1_end"
        if rel == w1 + 1:
            return "w1_sp"
        return f"seed+{rel}"
    if rel == len(seed_lower):
        return "seed_end"
    return f"end-{len(query) - cp}"


class MissedGeneratorEN:

    def __init__(self, lang: str = "en"):
        self.lang = lang
        self.sfx = SuffixGeneratorEN(lang=lang)
        self.pfx = PrefixGeneratorEN(lang=lang)

    # ── сломанные варианты ───────────────────────────────────────────────

    def broken_variants(self, seed: str) -> SeedAnalysis:
        s = " ".join(seed.lower().split())
        words = s.split()
        a = SeedAnalysis(seed=s, words=words, word_count=len(words))
        cand: List[Tuple[str, str, str, str]] = []
        for idx, w in enumerate(words):
            if _breakable(w):
                br = word_breakages(w)
            elif re.search(r"\d", w):
                br = model_breakages(w)
            else:
                continue
            for group, kind, nw, _off in br:
                ws = list(words)
                ws[idx] = nw
                cand.append((group, kind, f"{kind}_w{idx + 1}", " ".join(ws)))
        for k in range(1, len(words)):
            left, right = " ".join(words[:k]), " ".join(words[k:])
            for kind, sep in BOUNDARY_KINDS_EN:
                cand.append(("bound", kind, f"{kind}_b{k}", f"{left}{sep}{right}"))

        in_suffix = {v for _k, _t, v in self.sfx._morph_seed_variants(words)}
        seen: Set[str] = set()
        for group, kind, tag, v in cand:
            if v == s:
                why = "same_as_seed"
            elif v in in_suffix:
                why = "in_suffix_morph"
            elif v in seen:
                why = "duplicate"
            else:
                seen.add(v)
                a.variants.append((group, kind, tag, v))
                continue
            a.skipped[why] = a.skipped.get(why, 0) + 1
        return a

    def analyze_seed(self, seed: str) -> SeedAnalysis:
        return self.broken_variants(seed)

    # ── карта ────────────────────────────────────────────────────────────

    def generate(self, seed: str, include_suffix: bool = True, include_prefix: bool = True,
                 **_ignored) -> Tuple[SeedAnalysis, List[MissedQueryEN]]:
        """
        → (анализ, запросы). Флаги парсера (include_letters, include_morph …) карте не нужны и игнорируются:
        у неё один блок — базовые наборы на сломанных вариантах.
        """
        a = self.broken_variants(seed)
        out: List[MissedQueryEN] = []
        seen: Set[tuple] = set()

        def add(src, side: str, stype: str, group: str, kind: str, tag: str, v: str):
            cp = src.cp_override
            key = (src.query, cp, tuple(src.agents or ()), src.client_override,
                   tuple(sorted(src.extra_params.items())) if src.extra_params else ())
            if key in seen:
                return
            seen.add(key)
            base_label = src.suffix_label.split("|", 1)[1] if "|" in src.suffix_label else src.suffix_label
            tagf = cp_tag_sfx if side == "sfx" else cp_tag_pfx
            out.append(MissedQueryEN(
                query=src.query, suffix_val=src.suffix_val, suffix_label=f"{tag}|{side}|{base_label}",
                suffix_type=stype, priority=1, markers=["missed", side, group, kind],
                cp_override=cp, variant=src.variant, is_new_research=True,
                agents=tuple(src.agents or ("chrome", "firefox")), seed_variant=tag, morph_kind=kind,
                client_override=src.client_override,
                extra_params=dict(src.extra_params) if src.extra_params else None,
                side=side, break_group=group, variant_text=v, cp_tag=tagf(src.query, cp, v)))

        for group, kind, tag, v in a.variants:
            if include_suffix:
                for q in self.sfx._build_base_set(v, kind, tag):
                    add(q, "sfx", SFX_TYPES[q.suffix_type], group, kind, tag, v)
            if include_prefix:
                for q in self.pfx._base_set(v, kind, tag):
                    add(q, "pfx", PFX_TYPES[q.suffix_type], group, kind, tag, v)
        if not out:
            raise MissedSeedError(
                "у сида нет сломанных вариантов, которых не было в картах суффикса и префикса "
                "(нет латинских слов от 3 букв, слов с цифрой и границ между словами)")
        return a, out

    # блоки «человеческая сессия» и мобильный в этой карте не строятся
    def human_session_queries(self, seed: str, *args, **kwargs) -> list:
        return []

    def mobile_block_queries(self, seed: str, *args, **kwargs) -> list:
        return []

    def summary(self, analysis: SeedAnalysis, queries: List[MissedQueryEN]) -> Dict:
        by_type: Dict[str, int] = {}
        by_group: Dict[str, int] = {}
        for q in queries:
            by_type[q.suffix_type] = by_type.get(q.suffix_type, 0) + 1
        for g, _k, _t, _v in analysis.variants:
            by_group[g] = by_group.get(g, 0) + 1
        return {
            "seed": analysis.seed, "build": GENERATOR_BUILD, "word_count": analysis.word_count,
            "l_level": analysis.l_level, "total_generated": len(queries), "active": len(queries),
            "blocked": 0, "by_type": by_type, "blocked_details": [],
            "variants": len(analysis.variants), "variants_by_group": by_group,
            "variants_skipped": dict(analysis.skipped),
            "variant_list": [{"group": g, "kind": k, "tag": t, "text": v} for g, k, t, v in analysis.variants],
        }
