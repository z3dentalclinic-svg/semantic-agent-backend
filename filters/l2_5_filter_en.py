"""
l2_5_filter_en.py — слой 2.5 английской цепочки: модель Gemini перепроверяет ПРИНЯТЫЕ ключи (VALID).

Английская пара к filters/l2_5_filter.py (русский файл не меняется и отсюда не импортируется).
Построен по тому же принципу: принятые ключи уходят модели пачками по 20, в 4 потока; на каждый ключ
модель ставит 1 (оставить) или 0 (срезать). Срезанные уходят в result["anchors"] с пометкой L2_5_TRASH,
ошибка разбора ответа ключ НЕ режет.

Версия l25_en_0.1 (20.12.2026). В цепочку сервиса НЕ подключён: это заготовка для сверки моделей
(parser/l25_cmp_en.py). Модель, язык инструкции и формат ответа Andrew выбирает по итогам сверки.

Что передаётся модели
    системная инструкция — правила (отдельное поле systemInstruction, как в русской версии);
    сообщение            — регион, язык, SEED и пронумерованный список ключей.

Инструкция. Исходник — русский текст V3.2, утверждённый Andrew 27.07.2026 (SYSTEM_PROMPT_RU, слово в слово
из filters/l2_5_filter.py). Английский текст (SYSTEM_PROMPT_EN) — его перевод слово в слово, утверждён
Andrew 20.12.2026. Любая правка сначала вносится в русский текст, потом переводится. Новых условий в
английском тексте нет.

Регион. В английской цепочке гео — весь мир (решение Andrew 14.12.2026), поэтому в строку «Search region»
передаётся worldwide: третье и четвёртое условия инструкции остаются в тексте, но ничего не режут.

Что нового по сравнению с русским файлом (всё выключено по умолчанию, включается в настройках):
    • параметр temperature не передаётся моделям из NO_TEMPERATURE (Google вывел его из употребления
      начиная с gemini-3.5-flash-lite / gemini-3.6-flash);
    • ответ по схеме (use_schema): формат ответа задаёт responseSchema — массив ровно из N значений "0"/"1";
      в этом режиме из инструкции и сообщения убирается последняя строка про формат ответа (Google просит
      не повторять схему в тексте).

Ключ: env GEMINI_API_KEY. В журнал ключ не попадает: он передаётся только в заголовке x-goog-api-key.
"""

import os
import json
import time
import logging
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger(__name__)

L25_EN_BUILD = "l25_en_0.1"

# Модель по умолчанию — та же, что в русской версии. Замена — только по решению Andrew после сверки.
MODEL = "gemini-3.1-flash-lite"
API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"

# Цены, $ за 1 млн токенов (вход, выход), обычный режим. Проверено 20.12.2026 по странице цен Gemini API.
# Размышление оплачивается как выход: платный выход = output_tokens + thinking_tokens.
PRICES: Dict[str, Tuple[float, float]] = {
    "gemini-3.1-flash-lite": (0.25, 1.50),
    "gemini-3.5-flash-lite": (0.30, 2.50),
}
PRICE_IN, PRICE_OUT = PRICES[MODEL]

THINKING_LEVEL = "low"            # как в русской версии

# Модели, которым temperature не передаётся: Google вывел параметры выборки из употребления.
NO_TEMPERATURE = ("gemini-3.5-flash-lite", "gemini-3.6-flash", "gemini-3.8-flash")

# Ответ по схеме: задавать ли длину массива (minItems / maxItems). Если модель такие поля не принимает —
# сверка выключает их и оставляет только вид значений.
SCHEMA_BOUNDS = True

REGION_EN, LANGUAGE_EN = "worldwide", "English"        # гео — весь мир (Andrew 14.12.2026)
REGION_RU, LANGUAGE_RU = "весь мир", "английский"      # те же значения для русского текста инструкции

# ── Инструкция. Русский исходник V3.2 (утверждён Andrew 27.07.2026) — слово в слово из filters/l2_5_filter.py ──
SYSTEM_PROMPT_RU = """Проверь список ключевых слов. Дан SEED. Для каждого запроса вынеси вердикт: 1 (валид) или 0 (невалид).

Ставь 0 только если запрос:
— обрывок, склейка или битый порядок слов — живой человек так не ищет;
— по смыслу не может относиться к SEED ни в одном реальном поиске;
— содержит известное тебе название из другой страны, чем регион поиска;
— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска.

Иначе ставь 1.
Незнакомое слово или название — не повод для 0: считай его частью тематики SEED.
Гео, названное в самом SEED, — не повод для 0.
Ошибка человека в запросе (не та форма, не та характеристика) — не повод для 0.
Не выдумывай запросу оправданий.
Верни только строку из 1 и 0 через запятую, по числу запросов, без пояснений."""

# ── Английский перевод слово в слово (утверждён Andrew 20.12.2026) ──
SYSTEM_PROMPT_EN = """Check the list of keywords. A SEED is given. For each query give a verdict: 1 (valid) or 0 (invalid).

Put 0 only if the query:
— is a fragment, glued-together words or broken word order — a real person does not search like this;
— by its meaning cannot relate to the SEED in any real search;
— contains a name you know that is from a different country than the search region;
— names a street, district or place that you know does not exist in the city or country of the search.

Otherwise put 1.
An unfamiliar word or name is not a reason for 0: treat it as part of the SEED topic.
A location named in the SEED itself is not a reason for 0.
A person's mistake in the query (wrong form, wrong characteristic) is not a reason for 0.
Do not invent excuses for the query.
Return only a string of 1s and 0s separated by commas, one per query, with no explanations."""

SYSTEM_PROMPT = SYSTEM_PROMPT_EN       # какой текст идёт в работу — решит сверка (русский исходник или перевод)


def _without_format_line(prompt: str) -> str:
    """Инструкция без последней строки про формат ответа — для режима «ответ по схеме»."""
    return prompt.rsplit("\n", 1)[0]


@dataclass
class L2_5ConfigEN:
    api_key: str = ""
    region: str = REGION_EN
    language: str = LANGUAGE_EN
    batch_size: int = 20
    timeout: int = 120
    max_retries: int = 4          # = 5 попыток с нарастающей паузой
    max_parallel: int = 4         # 4 потока, как в русской версии
    thinking_level: str = THINKING_LEVEL
    model: str = MODEL
    price_in: float = PRICE_IN
    price_out: float = PRICE_OUT
    system_prompt: Optional[str] = None     # задан → вместо SYSTEM_PROMPT
    prompt_lang: str = "en"                 # язык строк сообщения: "en" или "ru" (под язык инструкции)
    use_schema: bool = False                # ответ по схеме (responseSchema) вместо строки «1,0,1»


def _build_user_prompt(region: str, language: str, seed: str, keywords: List[str],
                       prompt_lang: str = "en", format_line: bool = True) -> str:
    if prompt_lang == "ru":                 # строки — слово в слово из русской версии
        lines = [f"Регион поиска: {region}", f"Язык поиска: {language}", f'SEED: "{seed}"', "", "Запросы:"]
        tail = f"\nОтветь {len(keywords)} цифрами через запятую (только 1 или 0):"
    else:                                   # перевод тех же строк
        lines = [f"Search region: {region}", f"Search language: {language}", f'SEED: "{seed}"', "", "Queries:"]
        tail = f"\nAnswer with {len(keywords)} digits separated by commas (only 1 or 0):"
    for i, kw in enumerate(keywords, 1):
        lines.append(f"{i}. {kw}")
    if format_line:
        lines.append(tail)
    return "\n".join(lines)


def _payload(system_prompt: str, user_prompt: str, thinking_level: str, model: str,
             schema_n: Optional[int] = None) -> Dict[str, Any]:
    gen: Dict[str, Any] = {"thinkingConfig": {"thinkingLevel": thinking_level}}
    if model not in NO_TEMPERATURE:
        gen["temperature"] = 0
    if schema_n is not None:                # ответ — массив ровно из schema_n значений "0" / "1"
        gen["responseMimeType"] = "application/json"
        gen["responseSchema"] = {"type": "ARRAY", "items": {"type": "STRING", "enum": ["0", "1"]}}
        if SCHEMA_BOUNDS:
            gen["responseSchema"].update({"minItems": schema_n, "maxItems": schema_n})
    return {
        "systemInstruction": {"parts": [{"text": system_prompt}]},
        "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
        "generationConfig": gen,
    }


def _call_gemini(api_key: str, system_prompt: str, user_prompt: str, timeout: int, thinking_level: str,
                 model: str = MODEL, schema_n: Optional[int] = None) -> Tuple[str, Dict[str, Any]]:
    """Один запрос к Google Generative Language API. Ключ — только в заголовке, не в адресе."""
    import requests

    url = f"{API_BASE}/{model}:generateContent"
    try:
        response = requests.post(url, headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
                                 json=_payload(system_prompt, user_prompt, thinking_level, model, schema_n),
                                 timeout=timeout)
    except requests.exceptions.RequestException as e:
        raise Exception(f"Gemini network error: {type(e).__name__}")

    if response.status_code != 200:
        try:
            err = (response.json().get("error") or {})
            msg = f"{err.get('status', '')}: {str(err.get('message', ''))[:200]}"
        except Exception:
            msg = "no json body"
        raise Exception(f"Gemini API error {response.status_code} {msg}")

    try:
        data = response.json()
    except Exception as e:
        raise Exception(f"Gemini JSON parse error: {type(e).__name__}")

    cands = data.get("candidates")
    if not cands:
        raise Exception(f"Gemini no candidates (blockReason={(data.get('promptFeedback') or {}).get('blockReason')})")

    parts = (cands[0].get("content") or {}).get("parts") or []
    text = "".join(p.get("text", "") for p in parts if isinstance(p, dict)).strip()

    um = data.get("usageMetadata", {}) or {}
    diag = {
        "finish_reason": cands[0].get("finishReason"),
        "prompt_tokens": um.get("promptTokenCount", 0),
        "output_tokens": um.get("candidatesTokenCount", 0),    # видимый ответ
        "thinking_tokens": um.get("thoughtsTokenCount", 0),    # размышление
        "total_tokens": um.get("totalTokenCount", 0),
    }
    if not text:
        raise Exception(f"Gemini empty text (finishReason={cands[0].get('finishReason')})")
    return text, diag


def _parse_labels(response: str, expected_count: int, schema: bool = False) -> List[Optional[int]]:
    """Разбирает ответ в список 0/1; None — где вердикта нет."""
    labels: List[Optional[int]] = []
    if schema:
        try:
            arr = json.loads(response)
        except Exception:
            arr = []
        for v in arr if isinstance(arr, list) else []:
            s = str(v).strip()
            labels.append(int(s) if s in ("0", "1") else None)
    else:
        first_line = response.split('\n', 1)[0].strip()
        clean = ''.join(c for c in first_line if c.isdigit() or c in ', ')
        for p in [p.strip() for p in clean.split(',') if p.strip()]:
            try:
                v = int(p)
                labels.append(v if v in (0, 1) else None)
            except ValueError:
                labels.append(None)

    if len(labels) != expected_count:
        logger.warning(f"[L2.5/EN] ждали {expected_count} вердиктов, пришло {len(labels)}")
        while len(labels) < expected_count:
            labels.append(None)
        labels = labels[:expected_count]
    return labels


def _extract_keyword_string(kw) -> str:
    if isinstance(kw, dict):
        return kw.get("keyword", kw.get("query", ""))
    return str(kw)


def _process_batch(batch_idx: int, batch: List[str], seed: str, config: L2_5ConfigEN,
                   total_batches: int) -> Tuple[int, List[Optional[int]], float, Dict[str, int], str]:
    system_prompt = config.system_prompt or SYSTEM_PROMPT
    if config.use_schema:
        system_prompt = _without_format_line(system_prompt)
    user_prompt = _build_user_prompt(config.region, config.language, seed, batch,
                                     prompt_lang=config.prompt_lang, format_line=not config.use_schema)
    empty_usage = {"prompt_tokens": 0, "output_tokens": 0, "thinking_tokens": 0, "total_tokens": 0}
    last_error = ""
    for attempt in range(config.max_retries + 1):
        try:
            t0 = time.time()
            response, diag = _call_gemini(config.api_key, system_prompt, user_prompt, config.timeout,
                                          config.thinking_level, model=config.model,
                                          schema_n=len(batch) if config.use_schema else None)
            dt = time.time() - t0
            labels = _parse_labels(response, len(batch), schema=config.use_schema)
            usage = {k: diag.get(k, 0) for k in empty_usage}
            return batch_idx, labels, dt, usage, ""
        except Exception as e:
            last_error = str(e)[:260]
            if attempt < config.max_retries:
                wait = 2 ** attempt
                logger.warning(f"[L2.5/EN] пачка {batch_idx + 1}/{total_batches}, попытка {attempt + 1}: {last_error}. Повтор через {wait} с")
                time.sleep(wait)
    logger.error(f"[L2.5/EN] пачка {batch_idx + 1}/{total_batches} не прошла: {last_error}")
    return batch_idx, [None] * len(batch), 0.0, dict(empty_usage), last_error


def _run(keywords: List[Any], seed: str, config: L2_5ConfigEN) -> Tuple[List[Optional[int]], Dict[str, Any]]:
    """Ядро: принятые ключи — модели пачками, параллельно. Возвращает (вердикты по порядку, числа прогона)."""
    kw_strings = [_extract_keyword_string(k) for k in keywords]
    batches = [kw_strings[i:i + config.batch_size] for i in range(0, len(kw_strings), config.batch_size)]
    total_batches = len(batches)
    workers = min(config.max_parallel, total_batches) if total_batches else 1

    t_start = time.time()
    results: List[Optional[Tuple[int, List[Optional[int]], float, Dict[str, int], str]]] = [None] * total_batches
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {executor.submit(_process_batch, idx, batch, seed, config, total_batches): idx
                   for idx, batch in enumerate(batches)}
        for fut in as_completed(futures):
            r = fut.result()
            results[r[0]] = r
    wall = time.time() - t_start

    all_labels: List[Optional[int]] = []
    sum_prompt = sum_output = sum_think = sum_total = 0
    batch_times: List[float] = []
    errors: List[str] = []
    for idx in range(total_batches):
        r = results[idx]
        if r:
            all_labels.extend(r[1])
            u = r[3]
            sum_prompt += u.get("prompt_tokens", 0)
            sum_output += u.get("output_tokens", 0)
            sum_think += u.get("thinking_tokens", 0)
            sum_total += u.get("total_tokens", 0)
            if r[4]:
                errors.append(r[4])
            else:
                batch_times.append(round(r[2], 2))
        else:
            all_labels.extend([None] * len(batches[idx]))

    stats = {
        "model": config.model,
        "build": L25_EN_BUILD,
        "thinking_level": config.thinking_level,
        "prompt_lang": config.prompt_lang,
        "use_schema": config.use_schema,
        "input": len(kw_strings),
        "prompt_tokens": sum_prompt,
        "output_tokens": sum_output,
        "thinking_tokens": sum_think,
        "total_tokens": sum_total,
        # стоимость: вход × тариф + (выход + размышление) × тариф
        "cost_usd": round(sum_prompt / 1e6 * config.price_in + (sum_output + sum_think) / 1e6 * config.price_out, 6),
        "price_in": config.price_in,
        "price_out": config.price_out,
        "api_time_sec": round(sum(batch_times), 1),   # сумма по пачкам (если бы шли по одной)
        "wall_time_sec": round(wall, 1),              # время по часам (пачки идут параллельно)
        "batch_times": batch_times,
        "batches": total_batches,
        "failed_batches": len(errors),
        "errors": sorted(set(errors))[:3],
    }
    return all_labels, stats


def apply_l2_5_filter_en(result: Dict[str, Any], seed: str, enable_l2_5: bool = True,
                         config: Optional[L2_5ConfigEN] = None) -> Dict[str, Any]:
    """Чистит result["keywords"] (VALID). Интерфейс как у русского apply_l2_5_filter.

    Срезанные → result["anchors"] (anchor_reason="L2_5_TRASH"); ключ без вердикта НЕ режется.
    Ставит result["_l2_5_trace"] и result["l2_5_stats"].
    """
    if not enable_l2_5:
        return result
    if config is None:
        config = L2_5ConfigEN()
    config.api_key = os.environ.get("GEMINI_API_KEY", "").strip() or config.api_key

    valids = result.get("keywords", [])
    if not config.api_key:
        logger.warning("[L2.5/EN] GEMINI_API_KEY не задан — фильтр пропущен")
        result["l2_5_stats"] = {"error": "no_api_key", "input_valid": len(valids)}
        result["_l2_5_trace"] = []
        return result
    if not valids:
        result["l2_5_stats"] = {"input_valid": 0, "model": config.model}
        result["_l2_5_trace"] = []
        return result

    labels, stats = _run(valids, seed, config)
    result.setdefault("anchors", [])

    trace: List[Dict[str, Any]] = []
    kept: List[Any] = []
    n_valid = n_trash = n_error = 0
    for orig, lab in zip(valids, labels):
        kw = _extract_keyword_string(orig)
        if lab == 1:
            bucket = "VALID"; n_valid += 1
            kept.append(orig)
        elif lab == 0:
            bucket = "TRASH"; n_trash += 1
            result["anchors"].append({"keyword": kw, "anchor_reason": "L2_5_TRASH",
                                      "l2_5": {"label": "TRASH", "binary": 0, "source": config.model}})
        else:
            bucket = "ERROR"; n_error += 1
            kept.append(orig)               # вердикта нет → НЕ режем
        trace.append({"keyword": kw, "label": bucket, "binary": lab, "source": config.model})

    result["keywords"] = kept
    result["_l2_5_trace"] = trace
    stats.update({"l2_5_valid": n_valid, "l2_5_trash": n_trash, "l2_5_error": n_error})
    result["l2_5_stats"] = stats
    return result
