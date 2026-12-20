"""
seedless_action_gate.py — sag_0.1 (2026-11-28, Andrew «да»): шаг сразу после L1.5.

Зачем. Ключ без слов сида L0 отдаёт в GREY («seed не найден», tail=None), дальше L1.5
доказывает две оси: объект и действие. Действие L1.5 умеет доказывать пятью способами;
два из них действие сида не доказывают, а подменяют:
  • action_syn    — близость эмбеддингов слова к действию сида. На «доставка цветов»:
                    заказать 0.883, подарок 0.881, поставщик 0.884, дорога 0.881,
                    рождение 0.866–0.877 при пороге 0.87. Верные и неверные слова не разделяются,
                    значения плавают между прогонами → «букет на день рождения» то проходит, то нет.
  • advb_question — вопросительное наречие («сколько», «онлайн»). Правило сделано для ключей,
                    где действие есть; в ключе без действия («роза сколько стоит») оно его заменяет.
Идеи планировщика Google почти все без слов сида (688 из 717 на «доставка цветов»), и эти два
способа пропускали мусор до L3, где модель решает по каждому ключу отдельно.

Правило (формулировка согласована с Andrew). Ключ без слов сида принимается, только если в нём
есть само действие сида — слово в любой форме или словарный синоним. Близость эмбеддингов и
вопросительное наречие действие не заменяют.

Реализация. Своих порогов, слов и вызовов моделей нет: читается готовая отметка L1.5
(_l1_5_diag[].act.method). L1.5 не меняется.

Область. sag_0.1: только ключи из gate_keys — идеи планировщика Google, которых нет у парсера.
sag_0.2 (2026-11-28, Andrew: «можно подключить ко всему пайплайну»): gate_keys="all" → все ключи
без слов сида, любой источник. gate_keys=None → шаг не работает; множество → только эти ключи.

Откат: переменная окружения SEEDLESS_GATE_OFF=1 или не передавать gate_keys.
"""
import os
import logging
from typing import Any, Dict, Iterable, Optional

logger = logging.getLogger(__name__)

# BUILD = "sag_0.1"
# BUILD = "sag_0.2"
BUILD = "sag_0.3"
# Способы L1.5, которыми действие сида доказано точно:
#   substring / lemma   — само слово действия в ключе
#   ruwordnet           — словарный синоним (RuWordNet)
#   no_action_in_seed   — в сиде нет действия, доказывать нечего
EXACT_ACTION_METHODS = frozenset({"substring", "lemma", "ruwordnet", "no_action_in_seed"})
# sag_0.3 (20.12, Andrew: «rtx 3060 цена ташкент — тот же интент, зачем мы его режем»): правило — для ключей
# БЕЗ слов сида. L0 называет «seed не найден» и ключ, где сида нет целиком, а его объект есть («айфон 16 цена в
# узбекистане», «видеокарта ртх 3060 цена»). Если L1.5 нашёл в ключе само слово объекта сида (substring, lemma)
# или номер модели из сида (qualifier_model), слова сида в ключе есть — шаг его не трогает, решают L2 и L3.
# Откат: SEEDLESS_GATE_OBJ_OFF=1.
SEED_WORD_OBJECT_METHODS = frozenset({"substring", "lemma", "qualifier_model"})
ANCHOR_REASON = "SEEDLESS_NO_SEED_ACTION"
BLOCKED_BY = "seedless_action_gate"


def _norm(x: Any) -> str:
    return (x or "").lower().strip() if isinstance(x, str) else ""


def _kw(item: Any) -> str:
    if isinstance(item, str):
        return _norm(item)
    if isinstance(item, dict):
        return _norm(item.get("keyword") or item.get("query") or "")
    return ""


def reason_text(method: Optional[str], lemma: Optional[str]) -> str:
    how = {"action_syn": "близость эмбеддингов", "advb_question": "вопросительное наречие"}.get(method or "", method or "?")
    return f"нет действия сида: L1.5 засчитал «{lemma}» ({how}), а не само действие или словарный синоним"


def apply_seedless_action_gate(result: Dict[str, Any], gate_keys: Optional[Iterable[str]]) -> Dict[str, Dict[str, str]]:
    """Убирает из result["keywords_grey"] ключи без действия сида (см. шапку файла).
    Срезанные → result["anchors"]. Возвращает карту {kw: {blocked_by, reason}} для таблицы заблокированных.
    Ключ без записи в _l0_trace/_l1_5_diag не трогается."""
    if os.environ.get("SEEDLESS_GATE_OFF", "").strip() == "1" or not gate_keys:
        return {}
    grey = result.get("keywords_grey") or []
    # gate = {_norm(k) for k in gate_keys if isinstance(k, str)}        # sag_0.1: только переданные ключи
    if isinstance(gate_keys, str):
        if gate_keys != "all":
            return {}
        gate = {_kw(i) for i in grey}                                   # sag_0.2: все ключи
    else:
        gate = {_norm(k) for k in gate_keys if isinstance(k, str)}
    if not gate or not grey:
        return {}

    seedless = {_norm(r.get("keyword")) for r in (result.get("_l0_trace") or [])
                if isinstance(r, dict) and r.get("label") == "GREY"
                and r.get("decided_by") == "l0" and r.get("tail") is None}
    diag = {}
    for r in (result.get("_l1_5_diag") or []):
        if isinstance(r, dict) and r.get("keyword"):
            diag[_norm(r["keyword"])] = r

    kept, blocked = [], {}
    for item in grey:
        k = _kw(item)
        r = diag.get(k)
        act = (r or {}).get("act") if isinstance((r or {}).get("act"), dict) else None
        method = (act or {}).get("method")
        # sag_0.3: в ключе есть слово объекта сида — это не «ключ без слов сида»
        _obj = (r or {}).get("obj") if isinstance((r or {}).get("obj"), dict) else None
        _has_seed_word = (os.environ.get("SEEDLESS_GATE_OBJ_OFF", "").strip() != "1"
                          and (_obj or {}).get("method") in SEED_WORD_OBJECT_METHODS)
        # if (k in gate and k in seedless and r is not None and r.get("label") == "GREY"
        #         and method and method not in EXACT_ACTION_METHODS):          # sag_0.2
        if (k in gate and k in seedless and r is not None and r.get("label") == "GREY"
                and method and method not in EXACT_ACTION_METHODS and not _has_seed_word):
            text = item if isinstance(item, str) else (item.get("keyword") or item.get("query") or k)
            why = reason_text(method, (act or {}).get("matched_lemma"))
            result.setdefault("anchors", []).append({
                "keyword": text, "anchor_reason": ANCHOR_REASON,
                "seedless_gate": {"act_method": method, "act_lemma": (act or {}).get("matched_lemma")},
            })
            blocked[text] = {"blocked_by": BLOCKED_BY, "reason": why}
        else:
            kept.append(item)

    if blocked:
        result["keywords_grey"] = kept
        if "keywords_grey_count" in result:
            result["keywords_grey_count"] = len(kept)
    result["seedless_gate_stats"] = {"build": BUILD, "scope": ("all" if gate_keys == "all" else len(gate)), "checked": sum(1 for i in grey if _kw(i) in gate and _kw(i) in seedless),
                                     "cut": len(blocked)}
    logger.info(f"[SEEDLESS GATE] scope={len(gate)} cut={len(blocked)} grey: {len(grey)} → {len(kept)}")
    return blocked
