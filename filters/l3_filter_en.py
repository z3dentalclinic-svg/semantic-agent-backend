"""
l3_filter_en.py — слой 3 английской цепочки: сильная модель разбирает СПОРНЫЕ ключи (GREY).

Английская пара к filters/l3_filter.py (русский файл не меняется и отсюда не импортируется). Принцип тот же:
спорные ключи уходят модели пачками по 20, все пачки одновременно; на каждый ключ модель отвечает 1 (оставить)
или 0 (удалить). Оставленные становятся валидом, удалённые уходят в result["anchors"] с пометкой L3_TRASH.
Если ответа нет, ключ остаётся спорным: ошибка модели ключ не режет.

Версия l3_en_0.1 (23.12.2026) — первая сборка фильтра. До неё был только стенд сверки (parser/l3_cmp_en.py).
    • Инструкция — рабочая редакция rules2, слово в слово из ops/l3_en_prompt_frozen_2026-12-22.json; при случайной
      правке текста модуль не загрузится (сверка контрольной суммы). Новые редакции добавляются рядом отдельными
      вариантами (PROMPTS), рабочая остаётся как есть.
    • После строки сида в сообщение вставляются справка о сиде (три строки, как у судьи L2.5) и строка
      «Уточнения сида: …». Подтверждённые замены уточнения, которые нашёл L1.5 (l15_en_0.9,
      result["seed_qualifier_replacements"]), дописываются в скобках:
          Уточнения сида: no deposit (то же: no credit card, without credit card)
      Замер 22.12.2026: с такой строкой обе проверенные модели оставили 73 из 73 таких ключей и срезали 49 из 49
      ключей без условия.
    • Модель и уровень размышления — одна настройка (MODEL_SPEC). Решение Andrew 22.12.2026: на время разработки
      парсера — gemini-4-hydrogen (точнее всех), в рабочей версии — gpt-6-luna (быстрее и дешевле).

В цепочку сервиса НЕ подключён. Ключи поставщиков: env GEMINI_API_KEY / OPENAI_API_KEY — передаются только в
заголовках запросов и в журнал не попадают.
"""
import hashlib
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple

logger = logging.getLogger(__name__)

L3_EN_BUILD = "l3_en_0.1"      # первая сборка: инструкция rules2, справка о сиде, уточнения с подтверждёнными заменами

# Модель и уровень размышления одной строкой: «модель:уровень».
MODEL_SPEC = "gemini-4-hydrogen:low"             # на время разработки парсера (Andrew, 22.12.2026)
# MODEL_SPEC = "gpt-6-luna:low"                  # для рабочей версии (Andrew, 22.12.2026)
FALLBACK_SPEC = "gpt-6.1-terra:medium"           # запасная: если пачку не удалось получить от основной модели

# $ за 1 млн токенов: вход, выход (размышление — как выход). Проверено 21.12.2026 по страницам цен поставщиков.
PRICES: Dict[str, Tuple[float, float]] = {
    "gemini-4-hydrogen": (1.50, 7.50),
    "gemini-4-neon": (3.00, 15.00),
    "gemini-3.8-flash": (0.75, 3.75),
    "gpt-6-luna": (0.10, 0.50),
    "gpt-6.1-terra": (1.00, 5.00),
    "gpt-6.2-sol": (2.00, 10.00),
    "gpt-6.3-astra": (8.00, 40.00),
}
OPENAI_URL = "https://api.openai.com/v1/chat/completions"
GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{id}:generateContent"

REGION = "весь мир"              # гео — весь мир (Andrew, 14.12.2026)
LANGUAGE = "английский"
BATCH = 20
MAX_OUT = 16384

# ── Инструкция ────────────────────────────────────────────────────────────────────────────────────────────────────
# rules2 — РАБОЧАЯ редакция, заморожена 22.12.2026. Не править: новые редакции — только отдельными вариантами в PROMPTS.
SYSTEM_PROMPT_RULES2 = """Очисти список запросов от брака парсинга.

Удали (0) запрос, если он:
— обрывок, склейка или битый порядок слов;
— про другой объект или действие другого рода, чем сид (в справке это строка «Другое»);
— без уточнения сида или его синонима (уточнения названы в строке «Уточнения сида»; если строки нет — уточнений у сида нет);
— без города или страны, названных в сиде, или с другим городом или страной вместо них. «Near me» местом не считается: город вместо него — нормально.
Остальное оставь (1): цена, место, время, вид, характеристика, фирма вместе с объектом, отзывы, сравнения, проблемы, близкое действие с тем же объектом.

Ответь только цифрами через запятую: 1 (оставить) или 0 (удалить). Без пояснений и нумерации."""
RULES2_SHA256 = "1073c72b9408ee4c10b691426ee6fc8d5ac6a851bd25be480618d869a97886f5"
if hashlib.sha256(SYSTEM_PROMPT_RULES2.encode("utf-8")).hexdigest() != RULES2_SHA256:
    raise RuntimeError("рабочая инструкция L3 (rules2) изменена — верни текст из ops/l3_en_prompt_frozen_2026-12-22.json")

PROMPTS: Dict[str, str] = {"rules2": SYSTEM_PROMPT_RULES2}
PROMPT = "rules2"                # какая редакция работает

CARD_HEAD = "Справка о сиде:"
QUAL_HEAD = "Уточнения сида: "


@dataclass
class L3ConfigEN:
    model_spec: str = MODEL_SPEC
    fallback_spec: str = FALLBACK_SPEC       # пусто — без запасной модели
    prompt: str = PROMPT
    batch_size: int = BATCH
    threads: int = 32
    timeout: int = 180
    max_retries: int = 4
    region: str = REGION
    language: str = LANGUAGE
    openai_key: str = ""
    gemini_key: str = ""


# ── Сообщение ─────────────────────────────────────────────────────────────────────────────────────────────────────
def card_lines(card: Optional[Dict[str, Any]]) -> List[str]:
    """Три строки справки о сиде. Принимает и карточку make_seed_card (поле text с заголовком), и {"lines": […]}."""
    if not card:
        return []
    if card.get("lines"):
        return [str(x).strip() for x in card["lines"] if str(x).strip()][:3]
    lines = [ln.strip() for ln in str(card.get("text") or "").splitlines() if ln.strip()]
    if lines and lines[0].lower().startswith("справка о"):
        lines = lines[1:]
    return lines[:3]


def qualifier_line(qualifiers: Optional[Iterable[str]], replacements: Optional[Dict[str, Iterable[str]]] = None) -> str:
    """«no deposit (то же: no credit card, without credit card), mobile» — уточнения сида и их подтверждённые замены."""
    out = []
    rep = {str(k).strip().lower(): [str(x).strip() for x in (v or []) if str(x).strip()] for k, v in (replacements or {}).items()}
    for q in qualifiers or []:
        q = str(q).strip()
        if not q:
            continue
        same = rep.get(q.lower()) or []
        out.append(f"{q} (то же: {', '.join(same)})" if same else q)
    return ", ".join(out)


def build_user_prompt(seed: str, keywords: List[str], card: Optional[Dict[str, Any]] = None,
                      qualifiers: Optional[Iterable[str]] = None, replacements: Optional[Dict[str, Iterable[str]]] = None,
                      region: str = REGION, language: str = LANGUAGE) -> str:
    """Сообщение модели: как в русском L3, после строки сида — справка и уточнения."""
    lines = [f"Регион поиска: {region}", f"Язык поиска: {language}", f'Сид: "{seed}"']
    cl = card_lines(card)
    if cl:
        lines += [CARD_HEAD] + cl
    ql = qualifier_line(qualifiers, replacements)
    if ql:
        lines.append(QUAL_HEAD + ql)
    lines += ["", "Запросы:"]
    lines += [f"{i}. {kw}" for i, kw in enumerate(keywords, 1)]
    lines.append(f"\nОтветь {len(keywords)} цифрами через запятую (только 1 или 0):")
    return "\n".join(lines)


def parse_answer(text: str, n: int) -> Optional[List[int]]:
    """Ответ «1,0,1,…» → n значений 0/1. Строго: другое число значений или лишний текст — ответ не принят."""
    body = (text or "").strip()
    vals = re.findall(r"(?<![0-9])[01](?![0-9])", body)
    junk = re.sub(r"[01,\s.;]", "", body)
    if len(vals) != n or len(junk) > 12:
        return None
    return [int(v) for v in vals]


# ── Вызовы моделей ────────────────────────────────────────────────────────────────────────────────────────────────
class RateLimited(Exception):
    wait = 0.0


def _clean(msg: Any) -> str:
    msg = re.sub(r"(sk-|AIza|gsk_|key-)[A-Za-z0-9_\-]{6,}", "***", str(msg))
    msg = re.sub(r"\b(org|proj|user|acct|team)[_-][A-Za-z0-9]{6,}", "***", msg)
    return re.sub(r"\s+", " ", msg)[:90]


def _fail(name: str, r) -> Exception:
    try:
        err = r.json().get("error") or {}
        info = (f"{err.get('type') or err.get('status') or ''} {err.get('code') or ''}: {_clean(err.get('message', ''))}"
                if isinstance(err, dict) else _clean(err))
    except Exception:  # noqa: BLE001
        info = "без тела"
    text = f"{name} {r.status_code} {info}".strip()
    if r.status_code in (429, 503, 529) or "overload" in info.lower() or "rate" in info.lower():
        e = RateLimited(text)
        try:
            e.wait = float(r.headers.get("retry-after") or 0)
        except Exception:  # noqa: BLE001
            e.wait = 0.0
        return e
    return Exception(text)


def _call_openai(model: str, key: str, system: str, user: str, level: str, timeout: int) -> Tuple[str, Dict[str, int]]:
    import requests
    r = requests.post(OPENAI_URL, headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"}, timeout=timeout,
                      json={"model": model, "stream": False, "max_completion_tokens": MAX_OUT, "reasoning_effort": level,
                            "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]})
    if r.status_code != 200:
        raise _fail("openai", r)
    data = r.json()
    text = (data["choices"][0]["message"].get("content") or "").strip()
    u = data.get("usage") or {}
    if not text:
        raise Exception(f"openai пустой ответ (finish={data['choices'][0].get('finish_reason')})")
    return text, {"in": int(u.get("prompt_tokens") or 0), "out": int(u.get("completion_tokens") or 0),
                  "think": int((u.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0)}


def _call_gemini(model: str, key: str, system: str, user: str, level: str, timeout: int) -> Tuple[str, Dict[str, int]]:
    import requests
    r = requests.post(GEMINI_URL.format(id=model), headers={"Content-Type": "application/json", "x-goog-api-key": key}, timeout=timeout,
                      json={"systemInstruction": {"parts": [{"text": system}]}, "contents": [{"role": "user", "parts": [{"text": user}]}],
                            "generationConfig": {"maxOutputTokens": MAX_OUT, "thinkingConfig": {"thinkingLevel": level}}})
    if r.status_code != 200:
        raise _fail("gemini", r)
    data = r.json()
    cands = data.get("candidates") or []
    if not cands:
        raise Exception(f"gemini нет ответа (block={(data.get('promptFeedback') or {}).get('blockReason')})")
    parts = (cands[0].get("content") or {}).get("parts") or []
    text = "".join(p.get("text", "") for p in parts if isinstance(p, dict) and not p.get("thought")).strip()
    u = data.get("usageMetadata") or {}
    think = int(u.get("thoughtsTokenCount") or 0)
    if not text:
        raise Exception(f"gemini пустой ответ (finish={cands[0].get('finishReason')})")
    return text, {"in": int(u.get("promptTokenCount") or 0), "out": int(u.get("candidatesTokenCount") or 0) + think, "think": think}


def _key_for(model: str, cfg: L3ConfigEN) -> str:
    if model.startswith("gemini"):
        return (cfg.gemini_key or os.environ.get("GEMINI_API_KEY", "")).strip()
    return (cfg.openai_key or os.environ.get("OPENAI_API_KEY", "")).strip()


def _ask(spec: str, system: str, user: str, n: int, cfg: L3ConfigEN, retries: int) -> Tuple[Optional[List[int]], Dict[str, Any]]:
    """Одна пачка у одной модели, с повторами. → (ответы или None, учёт)."""
    model, _, level = spec.partition(":")
    key = _key_for(model, cfg)
    u_all = {"in": 0, "out": 0, "think": 0, "cost": 0.0, "retries": 0, "err": "", "sec": 0.0}
    if not key:
        u_all["err"] = "no_api_key"
        return None, u_all
    call = _call_gemini if model.startswith("gemini") else _call_openai
    pin, pout = PRICES.get(model, (0.0, 0.0))
    for attempt in range(retries + 1):
        t0 = time.time()
        try:
            text, u = call(model, key, system, user, level or "low", cfg.timeout)
            for k in ("in", "out", "think"):
                u_all[k] += u[k]
            u_all["cost"] += (u["in"] * pin + u["out"] * pout) / 1e6
            ans = parse_answer(text, n)
            if ans is None:
                raise ValueError(f"ответ не разобран: {len(re.findall(r'[01]', text))} значений вместо {n}")
            u_all["sec"], u_all["err"] = time.time() - t0, ""
            return ans, u_all
        except RateLimited as e:
            u_all["err"] = str(e)
            if attempt < retries and e.wait > 0:
                time.sleep(min(40.0, e.wait + 0.5))
        except ValueError as e:
            u_all["err"] = str(e)
        except Exception as e:  # noqa: BLE001
            u_all["err"] = _clean(f"{type(e).__name__}: {e}")
        u_all["retries"] += 1
        if attempt < retries:
            time.sleep(min(20, 2 ** attempt * 1.5))
    return None, u_all


def judge_keys(keys: List[str], seed: str, card: Optional[Dict[str, Any]] = None, qualifiers: Optional[Iterable[str]] = None,
               replacements: Optional[Dict[str, Iterable[str]]] = None,
               config: Optional[L3ConfigEN] = None) -> Tuple[List[Optional[int]], Dict[str, Any]]:
    """Ответы 1/0 по каждому ключу в порядке keys (None — ответа нет)."""
    cfg = config or L3ConfigEN()
    system = PROMPTS[cfg.prompt]
    quals = list(qualifiers if qualifiers is not None else ((card or {}).get("qualifiers") or []))
    order = sorted(range(len(keys)), key=lambda i: hashlib.sha256(f"l3ord|{seed}|{keys[i]}".encode("utf-8")).hexdigest())
    batches = [order[i:i + cfg.batch_size] for i in range(0, len(order), cfg.batch_size)]

    def one(idx: List[int]):
        part = [keys[i] for i in idx]
        user = build_user_prompt(seed, part, card, quals, replacements, cfg.region, cfg.language)
        ans, u = _ask(cfg.model_spec, system, user, len(part), cfg, cfg.max_retries)
        fb = False
        if ans is None and cfg.fallback_spec:
            ans, u2 = _ask(cfg.fallback_spec, system, user, len(part), cfg, 2)
            fb = ans is not None
            for k in ("in", "out", "think", "retries", "cost"):
                u[k] += u2[k]
            if ans is None:
                u["err"] = f"{u['err']} | запасная: {u2['err']}"
        return ans, u, fb

    t0 = time.time()
    if batches:
        with ThreadPoolExecutor(max_workers=max(1, min(cfg.threads, len(batches)))) as ex:
            res = list(ex.map(one, batches))
    else:
        res = []
    out: List[Optional[int]] = [None] * len(keys)
    st: Dict[str, Any] = {"build": L3_EN_BUILD, "model": cfg.model_spec, "prompt": cfg.prompt, "keys": len(keys), "batches": len(batches),
                          "in": 0, "out": 0, "think": 0, "cost_usd": 0.0, "retries": 0, "failed_batches": 0, "fallback_batches": 0, "errors": []}
    sec = []
    for idx, (ans, u, fb) in zip(batches, res):
        for k in ("in", "out", "think", "retries"):
            st[k] += u[k]
        st["cost_usd"] += u["cost"]
        st["fallback_batches"] += int(fb)
        if ans is None:
            st["failed_batches"] += 1
            st["errors"].append(u["err"])
            continue
        if fb:
            st["errors"].append(u["err"])
        sec.append(u["sec"])
        for i, v in zip(idx, ans):
            out[i] = v
    st["cost_usd"] = round(st["cost_usd"], 6)
    st["errors"] = sorted(set(e for e in st["errors"] if e))[:3]
    st["wall_time_sec"] = round(time.time() - t0, 1)
    st["batch_sec_median"] = round(sorted(sec)[len(sec) // 2], 2) if sec else None
    return out, st


def _kw(item: Any) -> str:
    if isinstance(item, dict):
        return str(item.get("keyword") or item.get("query") or "")
    return str(item)


def apply_l3_filter_en(result: Dict[str, Any], seed: str, enable_l3: bool = True, config: Optional[L3ConfigEN] = None,
                       card: Optional[Dict[str, Any]] = None, replacements: Optional[Dict[str, Iterable[str]]] = None) -> Dict[str, Any]:
    """Разбирает result["keywords_grey"]: 1 → result["keywords"], 0 → result["anchors"] (L3_TRASH), без ответа — остаётся спорным.

    card         — справка о сиде (make_seed_card из l2_5_filter_en): три строки и уточнения;
    replacements — подтверждённые замены уточнений; не переданы — берутся из result["seed_qualifier_replacements"].
    """
    if not enable_l3:
        return result
    grey = list(result.get("keywords_grey") or [])
    kws = [_kw(x) for x in grey]
    rep = replacements if replacements is not None else (result.get("seed_qualifier_replacements") or {})
    cfg = config or L3ConfigEN()
    model = cfg.model_spec.partition(":")[0]
    if grey and not _key_for(model, cfg) and not (cfg.fallback_spec and _key_for(cfg.fallback_spec.partition(":")[0], cfg)):
        logger.warning("[L3/EN] нет ключа поставщика — фильтр пропущен")
        result["l3_stats"] = {"build": L3_EN_BUILD, "input_grey": len(grey), "error": "no_api_key"}
        result["_l3_trace"] = []
        return result
    answers, st = judge_keys(kws, seed, card, None, rep, cfg)
    result.setdefault("keywords", [])
    result.setdefault("anchors", [])
    left, trace = [], []
    n = {"VALID": 0, "TRASH": 0, "ERROR": 0}
    for item, k, a in zip(grey, kws, answers):
        lab = "VALID" if a == 1 else ("TRASH" if a == 0 else "ERROR")
        n[lab] += 1
        if a == 1:
            result["keywords"].append(item)
        elif a == 0:
            result["anchors"].append({"keyword": k, "anchor_reason": "L3_TRASH", "l3": {"label": "TRASH", "source": cfg.model_spec}})
        else:
            left.append(item)
        trace.append({"keyword": k, "label": lab, "binary": a, "source": cfg.model_spec})
    result["keywords_grey"] = left
    result["_l3_trace"] = trace
    st.update({"input_grey": len(grey), "l3_valid": n["VALID"], "l3_trash": n["TRASH"], "l3_error": n["ERROR"]})
    result["l3_stats"] = st
    return result
