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

────────────────────────────────────────────────────────────────────────────────────────────────────────
Версия l25_en_0.2 (21.12.2026) — схема, выбранная Andrew по итогам сверок 20–21.12.2026.
Версия l25_en_0.3 (21.12.2026) — в запрос справки добавлена строка «Не сужай SEED…» (см. CARD_NO_NARROW_LINE).
Версия l25_en_0.4 (21.12.2026) — в запрос справки добавлена строка про уточнение SEED (см. CARD_QUALIFIER_LINE).
Версия l25_en_0.5 (21.12.2026) — строка 0.4 убрана (Andrew: «с этими уточнениями только хуже становится»).
    Уточнения сида теперь проверяет код. Сильная модель четвёртой строкой справки называет, какие слова самого
    SEED являются уточнениями («car hire no deposit» → no deposit). Судья этой строки не видит. Код смотрит,
    есть ли слово-уточнение в ключе (в любой форме); если нет — ключ не может стать валидом и идёт в спорные.
    В мусор из-за уточнения ничего не уходит.
Версия l25_en_0.6 (22.12.2026) — справку о сиде пишет GPT-6.3 Astra (уровень low) вместо Gemini 3.8 Flash.
    Решение Andrew по итогам сверки 12 моделей-авторов (parser/l3_writers_en.py): у Astra граница «то же самое /
    другое» вышла без ошибок во всех справках, у прежнего автора — в одной из четырёх. Запрос справки не менялся.
Версия l25_en_0.7 (22.12.2026) — ключ с тем же условием другими словами не штрафуется за отсутствие слова-уточнения.
    Решение Andrew: «car hire no credit card» при сиде «car hire no deposit» — валид, тот же интент. Есть ли в ключе
    условие, близкое к уточнению сида, определяет L1.5 (с версии l15_en_0.6, по модели векторов) и ставит пометку
    «то же условие». Для такого ключа проверка слова-уточнения не делается: корзину определяют оценка судьи и оценка
    парсинга, как у обычного ключа — с одним отличием: в мусор такой ключ не уходит («нет» судьи → спорные).
    Ключи без уточнения и без близкого условия L1.5 теперь отправляет в мусор сам,
    до L2.5 они не доходят.
Версия l25_en_0.8 (23.12.2026, ночь; Andrew разрешил менять тексты инструкций с бекапами).
    • Инструкция судьи v2: пятое условие прямо отсылает к строке справки «Другое». С прежней судья ставил 100 вакансиям
      и зарплатам при сиде «solicitors london» и сушилкам при сиде «what is a heat pump», хотя справка называет их
      другим. Замер на двух сидах целиком: пойманы все ключи про зарплаты, вакансии и стажировки и все сушилки.
    • «Нет» судьи больше не отправляет ключ в мусор сразу (TRASH_MAX_SCORE = 0): вместе с мусором v2 понижает и часть
      годных («8kw air to water heat pump», «aeg heat pump»), поэтому последнее слово — за L3.
    Откат: JUDGE_PROMPT = "v1", TRASH_MAX_SCORE = 0.70.
Версия l25_en_0.9 (23.12.2026, 03:10) — вопрос «how much …» считается уточнением о цене (price, cost), как в L0 0.6.
    Было: «how much is rtx 3060» при сиде «rtx 3060 price» судья оценивал в 99, но код не видел слова price и отправлял
    ключ в спорные; там часть таких ключей терялась («how much is rtx 3060», «how much rtx 3060» — в мусоре).
    Откат: PRICE_QUESTION = "".
Версия l25_en_0.10 (23.12.2026, 13:16, решение Andrew) — возвращено прежнее правило мусора, с одним исключением.
    • TRASH_MAX_SCORE снова 0.70: «нет» судьи при слабой оценке парсинга — сразу мусор, L3 такие ключи не проверяет.
      Правку 0.8 (любое «нет» — в спорные) Andrew не одобрил: в L3 уходил лишний мусор (487 ключей на 13 сидах, годных среди них 115).
    • Исключение — двойной ключ: наш предмет стоит вместе с другим («iphone and laptop repair», «can you donate blood after
      taking ibuprofen»). Судья видит второй предмет и ставит «нет», поэтому такой ключ идёт в спорные, к L3. Пометку ставит
      L0 (0.7, double_link) по служебным словам языка, без моделей и без списков под тему. Инструкция судьи не менялась.
      Замер на тех же 487 ключах: помечено 83, из них годных 68.
      Прогон 23.12.2026 на четырёх сидах (can you take ibuprofen, iphone repair, best women's running shoes, what is a heat pump):
      «нет» при слабой оценке — 457 ключей; двойных 83 (годных 68), L3 оставил 66 годных и 3 мусорных; 374 — сразу в мусор
      (среди них 44 годных без связки). Решения по остальным ключам не изменились. Andrew утвердил версию рабочей (13:30).
    Откат к 0.9: TRASH_MAX_SCORE = 0.0. Правило без исключения: KEEP_DOUBLE = False.
В цепочку сервиса по-прежнему НЕ подключён. Код версии 0.1 оставлен ниже без изменений (им пользуется
стенд parser/l25_cmp_en.py); прежняя функция применения переименована в apply_l2_5_filter_en_v01.

Цель слоя (Andrew, 21.12.2026): в валиде должен остаться только валид; сомнительное уходит в спорные,
где его разберёт L3; выбросить мусор — вторая по важности задача; скорость и цена — третья.

Как работает 0.2
    1. Справка о сиде. Сильная модель (CARD_MODEL) один раз на сид пишет три строки: что ищет человек,
       что считать тем же самым, что — другим. Запрос (CARD_SYSTEM_RU) содержит принципы Andrew.
       Справку нужно запускать ВМЕСТЕ С ПАРСИНГОМ (make_seed_card), а в релевантном поиске — сразу на
       все поиски (make_seed_cards), чтобы к началу фильтров она была готова (решение Andrew 21.12.2026).
    2. Судья. Принятые ключи перемешиваются (порядок считается по тексту ключа, одинаков при повторе),
       режутся на пачки по 20 и уходят модели JUDGE_MODEL в JUDGE_THREADS потоков — ОДИН прогон
       (решение Andrew 21.12.2026: два прогона — долго). На каждый ключ модель ставит оценку 0–100.
    3. Решение принимает код, складывая оценку модели и оценку парсинга (число 0…1, которое считает
       пре-фильтр: сколько парсеров принесли ключ и какой у Google тип подсказки):
           оценка модели ≥ YES_MIN и оценка парсинга ≥ VALID_MIN_SCORE → ВАЛИД (остаётся в keywords)
           оценка модели ≤ NO_MAX  и оценка парсинга <  TRASH_MAX_SCORE → МУСОР (anchors, L2_5_TRASH)
           всё остальное, включая ключ без оценки, → СПОРНЫЕ (keywords_grey, к L3)

Границы подобраны на размеченной выборке 745 ключей и двух сидах целиком (3 055 ключей) и считаются
предварительными. Ключи: env OPENAI_API_KEY (судья и, с 0.6, справка); в журнал не попадают.
GEMINI_API_KEY нужен, только если автором справки снова назначена модель Gemini (откат к 0.5).
"""

import os
import json
import time
import logging
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger(__name__)

# L25_EN_BUILD = "l25_en_0.1"    # заготовка для сверки моделей: Gemini, вердикт 1/0
# L25_EN_BUILD = "l25_en_0.2"    # Luna, один прогон, справка о сиде, оценка парсинга, три корзины
# L25_EN_BUILD = "l25_en_0.3"    # в запрос справки добавлена строка «Не сужай SEED…» (Andrew, 21.12.2026)
# L25_EN_BUILD = "l25_en_0.4"    # в запрос справки добавлена строка про уточнение SEED (Andrew, 21.12.2026: «да считаем не валидом»)
# L25_EN_BUILD = "l25_en_0.5"    # уточнения сида проверяет код: сильная модель называет слова-уточнения, ключ без них — в спорные
# L25_EN_BUILD = "l25_en_0.6"    # справку о сиде пишет GPT-6.3 Astra (Andrew, 22.12.2026, по итогам сверки авторов)
# L25_EN_BUILD = "l25_en_0.7"    # ключ с тем же условием другими словами (пометка L1.5) не штрафуется за отсутствие слова-уточнения
# L25_EN_BUILD = "l25_en_0.8"    # инструкция судьи v2 (сверка со строкой «Другое»); «нет» судьи — всегда в спорные, мусор решает L3
# L25_EN_BUILD = "l25_en_0.9"    # «how much …» — это уточнение о цене (как в L0 0.6)
L25_EN_BUILD = "l25_en_0.10"     # «нет» судьи при слабой оценке парсинга — снова мусор; двойной ключ (пометка L0 0.7) — в спорные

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


# До 0.2 эта функция называлась apply_l2_5_filter_en. Оставлена для отката: Gemini, вердикт 1/0, две корзины.
def apply_l2_5_filter_en_v01(result: Dict[str, Any], seed: str, enable_l2_5: bool = True,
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


# ══════════════════════════════════════════════════════════════════════════════════════════════════════
# Версия 0.2: справка о сиде + судья Luna (один прогон) + оценка парсинга → три корзины
# ══════════════════════════════════════════════════════════════════════════════════════════════════════

import hashlib

# Судья — модель, которая ставит оценку каждому ключу. Выбор Andrew 21.12.2026 по итогам сверки.
JUDGE_MODEL = "gpt-6-luna"
JUDGE_EFFORT = "low"
JUDGE_PRICES: Tuple[float, float] = (0.10, 0.50)     # $ за 1 млн токенов: вход, выход (размышление — как выход)
JUDGE_BATCH = 20
JUDGE_THREADS = 32                                   # замер 21.12.2026: 3 055 ключей за 22,5 с, отказов нет
OPENAI_URL = "https://api.openai.com/v1/chat/completions"

# Сильная модель — пишет справку о сиде, один вызов на сид.
# CARD_MODEL = "gemini-3.8-flash"                                                              (до 0.6)
# CARD_THINKING = "medium"                                                                     (до 0.6)
# CARD_PRICES: Tuple[float, float] = (0.75, 3.75)      # до 31.12.2026; с 01.01.2027 — 1.50 / 7.50   (до 0.6)
CARD_MODEL = "gpt-6.3-astra"         # 0.6: автор справки (Andrew, 22.12.2026). Замер: 63 справки, 3,5–6,7 с, 0,83 цента
CARD_THINKING = "low"                # уровень размышления автора (reasoning_effort у OpenAI, thinkingLevel у Gemini)
CARD_PRICES_BY_MODEL: Dict[str, Tuple[float, float]] = {      # $ за 1 млн токенов: вход, выход
    "gpt-6.3-astra": (8.00, 40.00),
    "gemini-3.8-flash": (0.75, 3.75),                         # до 31.12.2026; с 01.01.2027 — 1.50 / 7.50
}
CARD_PRICES: Tuple[float, float] = CARD_PRICES_BY_MODEL[CARD_MODEL]
CARD_TITLE = "Справка о SEED:"
CARD_TIMEOUT = 60

# Границы. Оценка модели — 0…100, оценка парсинга — 0…1 (поле f пре-фильтра).
YES_MIN = 90                 # оценка модели не ниже — «да»
NO_MAX = 10                  # оценка модели не выше — «нет»; между ними — сомнение, ключ идёт в спорные
VALID_MIN_SCORE = 0.62       # «да» + оценка парсинга не ниже → валид
# TRASH_MAX_SCORE = 0.0      # 0.8–0.9: в мусор L2.5 сам не отправлял — любое «нет» судьи уходило в спорные, решал L3
TRASH_MAX_SCORE = 0.70       # «нет» + оценка парсинга ниже → мусор (0.70 — граница «живой / спорный» в пре-фильтре); до 0.8 и с 0.10
KEEP_DOUBLE = True           # 0.10: двойной ключ (наш предмет вместе с другим, пометка L0) по «нет» судьи идёт в спорные, а не в мусор

# Инструкция судьи. Основа — русский текст V3.2 (Andrew, 27.07.2026). Отличия, проверенные в сверке 21.12.2026:
#   • пятое условие «про другой объект или другое действие» (условие Andrew от 20.12.2026 с уточнением);
#   • добавлена строка «Каждый запрос оценивай отдельно: соседние запросы на оценку не влияют»;
#   • оценка 0–100 вместо вердикта 1/0 (Andrew, 21.12.2026: «промт даёт в процентах каждому ключу значение»).
SYSTEM_PROMPT_JUDGE_RU = """Проверь список ключевых слов. Дан SEED. Для каждого запроса поставь оценку от 0 до 100 — насколько ты уверен, что он валиден: 100 — точно валид, 0 — точно невалид.

Снижай оценку только если запрос:
— обрывок, склейка или битый порядок слов — живой человек так не ищет;
— по смыслу не может относиться к SEED ни в одном реальном поиске;
— содержит известное тебе название из другой страны, чем регион поиска;
— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска;
— про другой объект или другое действие, чем SEED: слова SEED в нём есть, но человек ищет не это.

Иначе ставь 100.
Незнакомое слово или название — не повод снижать оценку: считай его частью тематики SEED.
Гео, названное в самом SEED, — не повод снижать оценку.
Ошибка человека в запросе (не та форма, не та характеристика) — не повод снижать оценку.
Не выдумывай запросу оправданий.
Каждый запрос оценивай отдельно: соседние запросы на оценку не влияют.
Верни только числа от 0 до 100 через запятую, по числу запросов, без пояснений."""
JUDGE_TAIL_RU = "\nОтветь {n} числами от 0 до 100 через запятую:"

# 23.12.2026 (ночь; Andrew 00:23: «тексты менять можешь, но должен делать бекапы»). Прогон на 13 сидах показал: судья не
# сверяется со строкой справки «Другое» и ставит 100 вакансиям и зарплатам при сиде «solicitors london» (300 ключей) и
# сушилкам с тепловым насосом при сиде «what is a heat pump» (194 ключа), хотя справка называет их другим.
# Редакции инструкции судьи: v1 — рабочая 0.2–0.7, v2 — та же, но пятое условие прямо отсылает к строке «Другое».
_JUDGE_OTHER_V1 = "— про другой объект или другое действие, чем SEED: слова SEED в нём есть, но человек ищет не это."
_JUDGE_OTHER_V2 = (_JUDGE_OTHER_V1 + " Сверяй со строкой справки «Другое»: запрос подходит под неё — ставь 0.")
assert SYSTEM_PROMPT_JUDGE_RU.count(_JUDGE_OTHER_V1) == 1
JUDGE_PROMPTS: Dict[str, str] = {
    "v1": SYSTEM_PROMPT_JUDGE_RU,
    "v2": SYSTEM_PROMPT_JUDGE_RU.replace(_JUDGE_OTHER_V1, _JUDGE_OTHER_V2),
}
# JUDGE_PROMPT = "v1"        # (до 0.8)
JUDGE_PROMPT = "v2"          # какая редакция работает (0.8)

# Запрос, которым сильная модель пишет справку о сиде (вторая редакция, с принципами Andrew).
CARD_SYSTEM_RU_V2 = """Мы чистим список подсказок Google, собранных по исходной фразе SEED. Проверяющей модели нужна короткая справка о SEED, чтобы она отличала запросы про то же самое от запросов про другое.

Принципы владельца продукта:
— Нужен как можно более широкий набор реальных запросов по теме SEED. Любые вопросы и уточнения про тот же объект — то же самое: цена, место, время, вид, характеристика, фирма, отзывы, сравнение, проблемы.
— Версии и варианты той же модели — то же самое.
— Близкое действие с тем же объектом (например, ремонт вместо установки) — то же самое.
— Другое — только когда человеку нужен другой объект или действие другого рода (покупка или продажа вместо услуги, финансирование вместо аренды, работа, обучение): слова SEED в запросе есть, но ищет он не это.

Напиши ровно три строки, без вступлений и пояснений:
Что ищет человек: <одной фразой — какой объект и какое действие>
То же самое: <какие добавки оставляют запрос тем же — категориями, через запятую>
Другое: <какие запросы со словами SEED на самом деле про другой объект или действие другого рода — категориями, через запятую>
Пиши категориями, без названий фирм, городов и моделей. Не длиннее 60 слов."""

# 0.3. Строка «Не сужай SEED…». Причина: 21.12.2026 сильная модель в одной из пяти справок по сиду
# «mobile tyre fitting near me» сама сузила объект до автомобильных шин и записала в «Другое» «неавтомобильные
# покрышки» — судья отправил в мусор 178 ключей про шины тракторов, сельхозтехники и мотоциклов.
# Текст строки утверждён Andrew 21.12.2026 («правку про справку обязательно делаем»).
CARD_NO_NARROW_LINE = "— Не сужай SEED: если вид или тип объекта в SEED не назван, все его виды и типы — то же самое."
_CARD_AFTER = "— Версии и варианты той же модели — то же самое.\n"
assert CARD_SYSTEM_RU_V2.count(_CARD_AFTER) == 1
# CARD_SYSTEM_RU = CARD_SYSTEM_RU_V2                    # до 0.3
# CARD_SYSTEM_RU = CARD_SYSTEM_RU_V2.replace(_CARD_AFTER, _CARD_AFTER + CARD_NO_NARROW_LINE + "\n")     # 0.3
CARD_SYSTEM_RU_V3 = CARD_SYSTEM_RU_V2.replace(_CARD_AFTER, _CARD_AFTER + CARD_NO_NARROW_LINE + "\n")    # текст 0.3 (откат)

# 0.4. Строка про уточнение SEED. Причина: ключи без уточняющего слова сида («tyre fitting dublin» при сиде
# «mobile tyre fitting near me», «car hire dublin» при сиде «car hire no deposit») попадали то в валид, то в спорные —
# как повезёт со справкой. Решение Andrew 21.12.2026: такие ключи — не валид (как ключи без цены при «rtx 3060 price»).
CARD_QUALIFIER_LINE = "— Если в SEED есть уточнение (условие, способ, признак), запрос без него — другое."
_CARD_AFTER2 = "слова SEED в запросе есть, но ищет он не это.\n"
assert CARD_SYSTEM_RU_V3.count(_CARD_AFTER2) == 1
# CARD_SYSTEM_RU = CARD_SYSTEM_RU_V3.replace(_CARD_AFTER2, _CARD_AFTER2 + CARD_QUALIFIER_LINE + "\n")     # 0.4
CARD_SYSTEM_RU_V4 = CARD_SYSTEM_RU_V3.replace(_CARD_AFTER2, _CARD_AFTER2 + CARD_QUALIFIER_LINE + "\n")    # текст 0.4 (откат)

# 0.5. Четвёртая строка справки — слова-уточнения самого SEED. Основа — текст 0.3 (без строки 0.4).
CARD_QUAL_PREFIX = "Уточнения:"
CARD_QUAL_SPEC = ("Уточнения: <слова из SEED, которые сужают запрос — условие, способ, признак или то, что именно человек "
                  "хочет узнать; без них запрос становится шире или про другое. Выпиши их точно как в SEED, через запятую. "
                  "Объект, действие, место, оценочные и вопросительные слова уточнением не считай. "
                  "Если уточнений нет — напиши «нет»>")
_CARD_3 = "Напиши ровно три строки, без вступлений и пояснений:\n"
_CARD_4 = "Напиши ровно четыре строки, без вступлений и пояснений:\n"
_CARD_TAIL_3 = "Пиши категориями, без названий фирм, городов и моделей. Не длиннее 60 слов."
_CARD_TAIL_4 = "Первые три строки пиши категориями, без названий фирм, городов и моделей, не длиннее 60 слов."
assert CARD_SYSTEM_RU_V3.count(_CARD_3) == 1 and CARD_SYSTEM_RU_V3.count(_CARD_TAIL_3) == 1
CARD_SYSTEM_RU = (CARD_SYSTEM_RU_V3.replace(_CARD_3, _CARD_4)
                  .replace(_CARD_TAIL_3, CARD_QUAL_SPEC + "\n" + _CARD_TAIL_4))
# 22.12.2026: пробные строки справки «Равнозначные» и «Близкие» (сильная модель называет условия, равнозначные уточнению
# сида) проверены на 26 справках и убраны — Andrew: «я боюсь, что модель не угадает… последнюю правку можно убрать».
# Модель называла точные замены (at home, ladies, used), но не «no credit card» при «no deposit» и не «emergency» при
# «mobile». В решениях фильтра эти строки не участвовали. Код с ними: коммит 22bd4e7 ветки en-prefilter.


def _tokens(text: str) -> List[str]:
    """Слова строки: латинские буквы и цифры, в нижнем регистре («women's» → women, s)."""
    import re
    return re.findall(r"[a-z0-9]+", text.lower())


def _stem(word: str) -> str:
    """Грубая основа слова, чтобы deposit / deposits / deposited и price / prices / pricing считались одним словом."""
    w = word
    if len(w) > 4:
        if w.endswith("ies") and len(w) > 5:
            w = w[:-3] + "y"
        else:
            for suf in ("ings", "ing", "ers", "est", "ed", "es", "er", "s"):
                if w.endswith(suf) and len(w) - len(suf) >= 3:
                    w = w[:-len(suf)]
                    break
    if len(w) > 3 and w.endswith("e"):
        w = w[:-1]
    return w


def _parse_qualifiers(line: Optional[str], seed: str) -> Tuple[List[str], List[str]]:
    """Строка «Уточнения: …» → (принятые, отброшенные). Принимается только то, что целиком состоит из слов SEED."""
    if not line or ":" not in line:
        return [], []
    body = line.split(":", 1)[1].strip().strip(".").strip()
    if not body or body.lower().startswith(("нет", "none")) or body in ("-", "—"):
        return [], []
    seed_tokens = set(_tokens(seed))
    ok: List[str] = []
    dropped: List[str] = []
    for part in body.split(","):
        raw = part.strip().strip("«»\"'“”. ").lower()
        if not raw:
            continue
        toks = _tokens(raw)
        if toks and all(t in seed_tokens for t in toks):
            phrase = " ".join(toks)
            if phrase not in ok:
                ok.append(phrase)
        else:
            dropped.append(raw)
    return ok, dropped


# 0.9: вопрос о цене. Оборот языка, а не слово ниши; список уточнений о цене тот же, что в L0 (PRICE_QUALIFIERS).
PRICE_QUALIFIERS = frozenset({'price', 'prices', 'pricing', 'cost', 'costs'})
PRICE_QUESTION = 'how much'


def price_question(qualifier: str) -> bool:
    """Уточнение сида — про цену: его заменяет вопрос «how much …»."""
    t = _tokens(qualifier)
    return bool(PRICE_QUESTION and t) and all(w in PRICE_QUALIFIERS for w in t)


def missing_qualifier(keyword: str, qualifiers: List[str]) -> Optional[str]:
    """Первое уточнение сида, которого нет в ключе (None — все на месте). Сравнение по основам слов.

    В уточнении из нескольких слов проверяются слова от 4 букв («no deposit» → deposit), чтобы «without deposit»
    и «zero deposit» считались тем же; если таких слов нет — проверяются все.
    """
    if not qualifiers:
        return None
    have = {_stem(t) for t in _tokens(keyword)}
    how_much = bool(PRICE_QUESTION) and f' {PRICE_QUESTION} ' in f" {' '.join(_tokens(keyword))} "     # 0.9
    for q in qualifiers:
        if how_much and price_question(q):
            continue
        toks = _tokens(q)
        need = [t for t in toks if len(t) >= 4] or toks
        if not all(_stem(t) in have for t in need):
            return q
    return None



@dataclass
class L2_5JudgeConfig:
    openai_key: str = ""
    gemini_key: str = ""
    judge_model: str = JUDGE_MODEL
    judge_effort: str = JUDGE_EFFORT
    judge_prompt: str = JUDGE_PROMPT      # редакция инструкции судьи (JUDGE_PROMPTS)
    batch_size: int = JUDGE_BATCH
    threads: int = JUDGE_THREADS
    timeout: int = 90
    max_retries: int = 3
    card_model: str = CARD_MODEL
    card_thinking: str = CARD_THINKING
    yes_min: int = YES_MIN
    no_max: int = NO_MAX
    valid_min_score: float = VALID_MIN_SCORE
    trash_max_score: float = TRASH_MAX_SCORE
    region: str = REGION_RU
    language: str = LANGUAGE_RU
    check_qualifiers: bool = True        # 0.5: ключ без слова-уточнения сида не может стать валидом (False — как в 0.3)
    accept_same_condition: bool = True   # 0.7: пометка L1.5 «то же условие» снимает этот запрет (False — как в 0.6)
    keep_double: bool = KEEP_DOUBLE      # 0.10: двойной ключ по «нет» судьи — в спорные (False — в мусор, как до 0.8)


def make_seed_card(seed: str, api_key: Optional[str] = None, model: str = CARD_MODEL,
                   thinking: str = CARD_THINKING, timeout: int = CARD_TIMEOUT,
                   system_prompt: Optional[str] = None) -> Dict[str, Any]:
    """Справка о сиде от сильной модели: один вызов. Запускать вместе с парсингом. Исключений не бросает.

    Возвращает {"seed", "ok", "text" (заголовок + три строки или ""), "model", "sec", токены, "cost_usd", "error",
    "qualifiers" (слова-уточнения SEED, 0.5), "qualifiers_dropped" (названное моделью, но не из слов SEED)}.
    Строка «Уточнения: …» в "text" не входит: судья её не видит, по ней работает код.
    """
    # key = (api_key or os.environ.get("GEMINI_API_KEY", "")).strip()                             (до 0.6)
    is_gemini = model.startswith("gemini")               # 0.6: автор справки — модель OpenAI; Gemini оставлен для отката
    key = (api_key or os.environ.get("GEMINI_API_KEY" if is_gemini else "OPENAI_API_KEY", "")).strip()
    card: Dict[str, Any] = {"seed": seed, "ok": False, "text": "", "model": model, "sec": 0.0, "prompt_tokens": 0,
                            "output_tokens": 0, "thinking_tokens": 0, "cost_usd": 0.0, "error": "",
                            "qualifiers": [], "qualifiers_dropped": []}
    if not key:
        card["error"] = "no_api_key"
        return card
    user = f'Регион поиска: {REGION_RU}\nЯзык поиска: {LANGUAGE_RU}\nSEED: "{seed}"'
    t0 = time.time()
    try:
        # text, diag = _call_gemini(key, CARD_SYSTEM_RU, user, timeout, thinking, model=model)     (до 0.3)
        # text, diag = _call_gemini(key, system_prompt or CARD_SYSTEM_RU, user, timeout, thinking, model=model)   (до 0.6)
        if is_gemini:
            text, diag = _call_gemini(key, system_prompt or CARD_SYSTEM_RU, user, timeout, thinking, model=model)
        else:
            text, diag = _call_openai(key, system_prompt or CARD_SYSTEM_RU, user, timeout, thinking, model)
    except Exception as e:
        card["sec"] = round(time.time() - t0, 1)
        card["error"] = str(e)[:200]
        return card
    # lines = [ln.strip() for ln in text.splitlines() if ln.strip()][:3]                           (до 0.5)
    raw_lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    is_qual = lambda ln: ln.lower().startswith(CARD_QUAL_PREFIX.lower())
    lines = [ln for ln in raw_lines if not is_qual(ln)][:3]
    card["qualifiers"], card["qualifiers_dropped"] = _parse_qualifiers(next((ln for ln in raw_lines if is_qual(ln)), None), seed)
    for k in ("prompt_tokens", "output_tokens", "thinking_tokens"):
        card[k] = diag.get(k, 0)
    card["sec"] = round(time.time() - t0, 1)
    # card["cost_usd"] = round(card["prompt_tokens"] / 1e6 * CARD_PRICES[0]
    #                          + (card["output_tokens"] + card["thinking_tokens"]) / 1e6 * CARD_PRICES[1], 6)   (до 0.6)
    prices = CARD_PRICES_BY_MODEL.get(model, CARD_PRICES)
    card["cost_usd"] = round(card["prompt_tokens"] / 1e6 * prices[0]
                             + (card["output_tokens"] + card["thinking_tokens"]) / 1e6 * prices[1], 6)
    if len(lines) < 3:
        card["error"] = "short_answer"
        return card
    card["text"] = CARD_TITLE + "\n" + "\n".join(lines)
    card["ok"] = True
    return card


def make_seed_cards(seeds: List[str], api_key: Optional[str] = None, max_parallel: int = 8) -> Dict[str, Dict[str, Any]]:
    """Справки сразу на несколько сидов, параллельно — для релевантного поиска (основной сид и все варианты)."""
    uniq = list(dict.fromkeys(seeds))
    if not uniq:
        return {}
    with ThreadPoolExecutor(max_workers=max(1, min(max_parallel, len(uniq)))) as ex:
        cards = list(ex.map(lambda s: make_seed_card(s, api_key=api_key), uniq))
    return dict(zip(uniq, cards))


def _shuffled_order(keys: List[str], seed: str) -> List[int]:
    """Порядок отправки: по отпечатку текста ключа — перемешано, но одинаково при каждом запуске."""
    return sorted(range(len(keys)),
                  key=lambda i: hashlib.sha256(f"l25shuf1|{seed}|{keys[i]}".encode("utf-8")).hexdigest()[:12])


def _call_openai(api_key: str, system_prompt: str, user_prompt: str, timeout: int, effort: str,
                 model: str) -> Tuple[str, Dict[str, Any]]:
    """Один запрос к OpenAI Chat Completions (та же форма, что в filters/l3_filter.py). Ключ — только в заголовке."""
    import requests

    payload = {"model": model, "stream": False, "max_completion_tokens": 8192, "reasoning_effort": effort,
               "messages": [{"role": "system", "content": system_prompt}, {"role": "user", "content": user_prompt}]}
    try:
        r = requests.post(OPENAI_URL, headers={"Content-Type": "application/json", "Authorization": f"Bearer {api_key}"},
                          json=payload, timeout=timeout)
    except requests.exceptions.RequestException as e:
        raise Exception(f"OpenAI network error: {type(e).__name__}")
    if r.status_code != 200:
        try:
            err = (r.json().get("error") or {})
            msg = str(err.get("message", ""))[:160]
            if "sk-" in msg or "key" in msg.lower():
                msg = "(текст скрыт)"
            info = f"{err.get('type', '')} {err.get('code', '')}: {msg}"
        except Exception:
            info = "no json body"
        raise Exception(f"OpenAI API error {r.status_code} {info}")
    try:
        data = r.json()
        choice = data["choices"][0]
        text = (choice["message"].get("content") or "").strip()
        usage = data.get("usage", {}) or {}
        think = int((usage.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0)
        comp = int(usage.get("completion_tokens") or 0)
    except Exception as e:
        raise Exception(f"OpenAI answer parse error: {type(e).__name__}")
    if not text:
        raise Exception(f"OpenAI empty text (finish_reason={choice.get('finish_reason')})")
    return text, {"prompt_tokens": int(usage.get("prompt_tokens") or 0), "output_tokens": max(comp - think, 0),
                  "thinking_tokens": think}


def _parse_scores(text: str, n: int) -> List[Optional[int]]:
    """Ответ «85, 100, 0, …» → n чисел 0…100. Не то число значений — вся пачка без оценки."""
    first = text.strip().split("\n", 1)[0]
    parts = first.replace(";", ",").split(",")
    if len(parts) != n:
        return [None] * n
    out: List[Optional[int]] = []
    for part in parts:
        digits = "".join(ch for ch in part if ch.isdigit())
        out.append(min(100, int(digits)) if digits else None)
    return out


def judge_keys(keys: List[str], seed: str, card_text: str = "",
               config: Optional[L2_5JudgeConfig] = None) -> Tuple[List[Optional[int]], Dict[str, Any]]:
    """Оценки модели 0…100 по каждому ключу, в порядке keys (None — оценки нет). Один прогон."""
    cfg = config or L2_5JudgeConfig()
    key = (cfg.openai_key or os.environ.get("OPENAI_API_KEY", "")).strip()
    order = _shuffled_order(keys, seed)
    send = [keys[i] for i in order]
    batches = [send[i:i + cfg.batch_size] for i in range(0, len(send), cfg.batch_size)]
    anchor = f'SEED: "{seed}"'

    def one(idx: int):
        batch = batches[idx]
        user = _build_user_prompt(cfg.region, cfg.language, seed, batch, prompt_lang="ru", format_line=False)
        user += JUDGE_TAIL_RU.format(n=len(batch))
        if card_text:
            user = user.replace(anchor, anchor + "\n" + card_text, 1)
        last = ""
        for attempt in range(cfg.max_retries + 1):
            try:
                t0 = time.time()
                # text, diag = _call_openai(key, SYSTEM_PROMPT_JUDGE_RU, user, cfg.timeout, cfg.judge_effort, cfg.judge_model)   (до 23.12.2026)
                text, diag = _call_openai(key, JUDGE_PROMPTS[cfg.judge_prompt], user, cfg.timeout, cfg.judge_effort, cfg.judge_model)
                got = _parse_scores(text, len(batch))
                if all(x is None for x in got):
                    raise Exception("ответ не разобран как числа")
                return got, time.time() - t0, diag, ""
            except Exception as e:
                last = str(e)[:260]
                if attempt < cfg.max_retries:
                    time.sleep(2 ** attempt)
        return [None] * len(batch), 0.0, {}, last

    t_start = time.time()
    if batches and key:
        with ThreadPoolExecutor(max_workers=max(1, min(cfg.threads, len(batches)))) as ex:
            res = list(ex.map(one, range(len(batches))))
    else:
        res = [([None] * len(b), 0.0, {}, "no_api_key") for b in batches]
    wall = time.time() - t_start

    got_all: List[Optional[int]] = []
    tok = {"prompt_tokens": 0, "output_tokens": 0, "thinking_tokens": 0}
    times: List[float] = []
    errors: List[str] = []
    for got, dt, diag, err in res:
        got_all.extend(got)
        for k in tok:
            tok[k] += diag.get(k, 0)
        if err:
            errors.append(err)
        else:
            times.append(round(dt, 2))
    scores: List[Optional[int]] = [None] * len(keys)
    for j, i in enumerate(order):
        scores[i] = got_all[j]                               # оценка возвращается на место ключа
    cost = tok["prompt_tokens"] / 1e6 * JUDGE_PRICES[0] + (tok["output_tokens"] + tok["thinking_tokens"]) / 1e6 * JUDGE_PRICES[1]
    stats = {**tok, "cost_usd": round(cost, 6), "wall_time_sec": round(wall, 1), "batches": len(batches),
             "failed_batches": len(errors), "errors": sorted(set(errors))[:3], "model": cfg.judge_model,
             "effort": cfg.judge_effort, "threads": cfg.threads,
             "batch_sec_median": (sorted(times)[len(times) // 2] if times else None)}
    return scores, stats


# def decide(model_score: Optional[int], parse_score: Optional[float],
#            config: Optional[L2_5JudgeConfig] = None, missing: Optional[str] = None) -> Tuple[str, str]:      (до 0.7)
# def decide(model_score: Optional[int], parse_score: Optional[float],
#            config: Optional[L2_5JudgeConfig] = None, missing: Optional[str] = None,
#            same_condition: bool = False) -> Tuple[str, str]:                                              (до 0.10)
def decide(model_score: Optional[int], parse_score: Optional[float],
           config: Optional[L2_5JudgeConfig] = None, missing: Optional[str] = None,
           same_condition: bool = False, double: Optional[str] = None) -> Tuple[str, str]:
    """Корзина ключа и причина. Правило целиком здесь — модель в решении не участвует.

    missing — уточнение сида, которого нет в ключе (0.5): такой ключ валидом не становится, идёт в спорные.
    same_condition (0.7) — в ключе то же условие другими словами (пометка L1.5): такой ключ в мусор не уходит.
        Замер 22.12.2026: одному и тому же ключу «car hire … no credit card» судья в разных прогонах ставит то 100,
        то 0 (13 нулей из 49), а по решению Andrew это валид — поэтому «нет» судьи отправляет его в спорные, к L3.
    double (0.10) — связка двойного ключа (пометка L0: наш предмет вместе с другим): «нет» судьи отправляет его в спорные.
    """
    cfg = config or L2_5JudgeConfig()
    if model_score is None:
        return "GREY", "нет оценки модели"
    if parse_score is None:
        return "GREY", "нет оценки парсинга"
    if model_score >= cfg.yes_min:
        if parse_score >= cfg.valid_min_score:
            if missing:
                return "GREY", f"модель «да», но в ключе нет уточнения сида «{missing}»"
            return "VALID", "модель «да», оценка парсинга достаточна"
        return "GREY", "модель «да», но оценка парсинга низкая"
    if model_score <= cfg.no_max:
        if parse_score < cfg.trash_max_score:
            if same_condition:                                                                   # 0.7
                return "GREY", "модель «нет», но в ключе то же условие другими словами"
            if double and cfg.keep_double:                                                       # 0.10
                return "GREY", f"модель «нет», но ключ двойной: наш предмет вместе с другим («{double}»)"
            return "TRASH", "модель «нет», оценка парсинга низкая"
        return "GREY", "модель «нет», но ключ живой по парсингу"
    return "GREY", "модель сомневается"


def _parse_score_of(orig: Any, kw: str, parse_scores: Optional[Dict[str, float]]) -> Optional[float]:
    """Оценка парсинга ключа: из переданного словаря, иначе из самого ключа (поле f или pre.f)."""
    if parse_scores is not None and kw in parse_scores:
        return parse_scores[kw]
    if isinstance(orig, dict):
        if isinstance(orig.get("f"), (int, float)):
            return float(orig["f"])
        pre = orig.get("pre")
        if isinstance(pre, dict) and isinstance(pre.get("f"), (int, float)):
            return float(pre["f"])
    return None


# def apply_l2_5_filter_en(result: Dict[str, Any], seed: str, enable_l2_5: bool = True,
#                          config: Optional[L2_5JudgeConfig] = None, card: Optional[Dict[str, Any]] = None,
#                          parse_scores: Optional[Dict[str, float]] = None) -> Dict[str, Any]:           (до 0.7)
# def apply_l2_5_filter_en(result: Dict[str, Any], seed: str, enable_l2_5: bool = True,
#                          config: Optional[L2_5JudgeConfig] = None, card: Optional[Dict[str, Any]] = None,
#                          parse_scores: Optional[Dict[str, float]] = None,
#                          condition_same: Optional[Any] = None) -> Dict[str, Any]:                     (до 0.10)
def apply_l2_5_filter_en(result: Dict[str, Any], seed: str, enable_l2_5: bool = True,
                         config: Optional[L2_5JudgeConfig] = None, card: Optional[Dict[str, Any]] = None,
                         parse_scores: Optional[Dict[str, float]] = None,
                         condition_same: Optional[Any] = None,
                         double_keys: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    """Раскладывает result["keywords"] (принятые) на три корзины.

    ВАЛИД остаётся в result["keywords"]; СПОРНЫЕ переходят в result["keywords_grey"] (их разберёт L3);
    МУСОР — в result["anchors"] (anchor_reason="L2_5_TRASH"). Ставит result["_l2_5_trace"] и result["l2_5_stats"].

    card         — готовая справка о сиде (make_seed_card, запущенная вместе с парсингом). Не передана —
                   справка делается здесь же, это добавляет несколько секунд.
    parse_scores — оценки парсинга {ключ: f}; если не переданы, берутся из самих ключей (f или pre.f).
    condition_same (0.7) — ключи, у которых L1.5 нашёл то же условие другими словами («no credit card» при сиде с
                   «no deposit»). Не переданы — берутся из result["_l1_5_diag"] (пометка condition_zone == "same").
    double_keys (0.10) — двойные ключи {ключ: связка}, пометка L0 (double_link). Не переданы — берутся из result["_l0_trace"].
    Нет ключа OpenAI или ни у одного ключа нет оценки парсинга — фильтр пропускается, результат не меняется.
    """
    if not enable_l2_5:
        return result
    cfg = config or L2_5JudgeConfig()
    cfg.openai_key = (cfg.openai_key or os.environ.get("OPENAI_API_KEY", "")).strip()
    cfg.gemini_key = (cfg.gemini_key or os.environ.get("GEMINI_API_KEY", "")).strip()

    valids = result.get("keywords", [])
    base = {"build": L25_EN_BUILD, "input_valid": len(valids), "model": cfg.judge_model}
    if not cfg.openai_key:
        logger.warning("[L2.5/EN] OPENAI_API_KEY не задан — фильтр пропущен")
        result["l2_5_stats"] = {**base, "error": "no_api_key"}
        result["_l2_5_trace"] = []
        return result
    if not valids:
        result["l2_5_stats"] = base
        result["_l2_5_trace"] = []
        return result

    kws = [_extract_keyword_string(x) for x in valids]
    pscores = [_parse_score_of(o, k, parse_scores) for o, k in zip(valids, kws)]
    if all(p is None for p in pscores):
        logger.warning("[L2.5/EN] нет оценок парсинга — фильтр пропущен")
        result["l2_5_stats"] = {**base, "error": "no_parse_scores"}
        result["_l2_5_trace"] = []
        return result

    card_inline = card is None
    if card is None:
        # card = make_seed_card(seed, api_key=cfg.gemini_key, model=cfg.card_model, thinking=cfg.card_thinking)   (до 0.6)
        card_key = cfg.gemini_key if cfg.card_model.startswith("gemini") else cfg.openai_key
        card = make_seed_card(seed, api_key=card_key, model=cfg.card_model, thinking=cfg.card_thinking)
    card_text = card.get("text", "") if card.get("ok") else ""
    qualifiers = list(card.get("qualifiers") or []) if (cfg.check_qualifiers and card.get("ok")) else []

    # 0.7: ключи с пометкой L1.5 «то же условие» — им отсутствие слова-уточнения не засчитывается
    same: set = set()
    if cfg.accept_same_condition:
        if condition_same is not None:
            same = {" ".join(str(k).strip().lower().split()) for k in condition_same}
        else:
            same = {d.get("keyword") for d in (result.get("_l1_5_diag") or [])
                    if isinstance(d, dict) and (d.get("diag") or {}).get("condition_zone") == "same"}

    # 0.10: двойные ключи — наш предмет вместе с другим (пометка L0)
    norm = lambda k: " ".join(str(k).strip().lower().split())
    if double_keys is None:
        double_keys = {d.get("keyword"): d.get("double") for d in (result.get("_l0_trace") or []) if isinstance(d, dict) and d.get("double")}
    doubles = {norm(k): v for k, v in dict(double_keys or {}).items()}

    scores, stats = judge_keys(kws, seed, card_text, cfg)

    result.setdefault("anchors", [])
    result.setdefault("keywords_grey", [])
    trace: List[Dict[str, Any]] = []
    kept: List[Any] = []
    n = {"VALID": 0, "GREY": 0, "TRASH": 0}
    # n_miss = n_held = n_same = 0                                                              (до 0.10)
    n_miss = n_held = n_same = n_double = 0
    for orig, kw, ms, ps in zip(valids, kws, scores, pscores):
        # bucket, reason = decide(ms, ps, cfg)                                                   (до 0.5)
        miss = missing_qualifier(kw, qualifiers)
        same_cond = bool(miss) and " ".join(kw.strip().lower().split()) in same                  # 0.7
        if same_cond:
            miss = None
            n_same += 1
        # bucket, reason = decide(ms, ps, cfg, miss)                                             (до 0.7)
        # bucket, reason = decide(ms, ps, cfg, miss, same_condition=same_cond)                   (до 0.10)
        double = doubles.get(norm(kw))
        bucket, reason = decide(ms, ps, cfg, miss, same_condition=same_cond, double=double)
        n[bucket] += 1
        mark = {"label": bucket, "model_score": ms, "parse_score": ps, "reason": reason, "source": cfg.judge_model}
        if same_cond:
            mark["qualifier_same_condition"] = True
        if double:                                                                               # 0.10
            mark["double"] = double
            if bucket == "GREY" and decide(ms, ps, cfg, miss, same_condition=same_cond)[0] == "TRASH":
                mark["double_saved"] = True                  # без исключения ушёл бы в мусор
                n_double += 1
        if miss:
            mark["qualifier_missing"] = miss
            n_miss += 1
            if bucket == "GREY" and decide(ms, ps, cfg)[0] == "VALID":
                n_held += 1                                  # был бы валидом, если бы не уточнение
        if bucket == "VALID":
            kept.append(orig)
        elif bucket == "TRASH":
            result["anchors"].append({"keyword": kw, "anchor_reason": "L2_5_TRASH", "l2_5": mark})
        else:
            result["keywords_grey"].append(orig)
        trace.append({"keyword": kw, **mark})

    result["keywords"] = kept
    result["_l2_5_trace"] = trace
    stats.update(base)
    stats.update({"l2_5_valid": n["VALID"], "l2_5_grey": n["GREY"], "l2_5_trash": n["TRASH"],
                  "l2_5_no_score": sum(1 for x in scores if x is None),
                  "qualifiers": qualifiers, "l2_5_no_qualifier": n_miss, "l2_5_held_by_qualifier": n_held,
                  "l2_5_same_condition": n_same, "l2_5_double_saved": n_double,
                  "card": {"ok": bool(card.get("ok")), "inline": card_inline, "model": card.get("model"),
                           "sec": card.get("sec"), "cost_usd": card.get("cost_usd", 0.0), "error": card.get("error", "")},
                  "cost_total_usd": round(stats["cost_usd"] + (card.get("cost_usd", 0.0) or 0.0), 6),
                  "bounds": {"yes_min": cfg.yes_min, "no_max": cfg.no_max,
                             "valid_min_score": cfg.valid_min_score, "trash_max_score": cfg.trash_max_score}})
    result["l2_5_stats"] = stats
    return result
