"""
l3_cmp_en.py — сверка моделей для слоя 3 английской цепочки (судья спорных ключей).

Задача Andrew от 21.12.2026: перепроверить новые модели на СТАРОЙ инструкции русского L3 — сильные и слабые,
на разных уровнях размышления; число потоков подобрать так, чтобы видеть реальную скорость; выбрать 3–4
победителей (первое — точность, второе — скорость, третье — цена).

Что делает
    • берёт датасет спорных ключей по отпечаткам (ops/l3_en_want.json) из готовых результатов цепочки
      (out/l2-<сид>-mixed/result.jsonl.gz); сами ключи в репозитории и в журнале не появляются;
    • каждой модели отдаёт одни и те же пачки по 20 ключей со старой инструкцией (SYSTEM_PROMPT и
      _build_user_prompt из filters/l3_filter.py — русский файл не меняется, только читается);
    • все пачки модели идут одновременно (потоков не меньше, чем пачек — быстрее уже нельзя); если поставщик
      отвечает «слишком часто» или «перегружен», пачка повторяется с паузой, а отказ считается и попадает в итог;
    • для дорогих моделей сначала идут 3 пачки: по ним считается ожидаемая цена всего прогона, и слишком
      дорогой вариант не запускается;
    • на экран — только строки ответов 1/0 и числа; закрытый файл с ключами пишется в --save.

ПЛАТНЫЕ вызовы. Ничего не удаляет и не меняет, сервис не трогает. Ключи поставщиков берутся из окружения,
передаются только в заголовках и на экран не выводятся.

Запуск:  python -m parser.l3_cmp_en --out-base /opt/fgs/prefilter_en/out --want ops/l3_en_want.json --group weak
"""

import os
import re
import sys
import gzip
import json
import time
import hashlib
import argparse
import threading
import importlib.util
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# L3_CMP_EN_BUILD = "l3_cmp_en_0.1"
# L3_CMP_EN_BUILD = "l3_cmp_en_0.2"    # потоки по поставщикам (Groq — 2, пауза по подсказке поставщика); из текста ошибок убраны номера организаций

# L3_CMP_EN_BUILD = "l3_cmp_en_0.3"    # предел времени запуска (--max-seconds): длинный запуск занимает общую очередь задач сервера

# L3_CMP_EN_BUILD = "l3_cmp_en_0.4"    # пробные варианты инструкции (--prompt): справка о сиде, уточнения, правила

# L3_CMP_EN_BUILD = "l3_cmp_en_0.5"    # вторая редакция правил (rules2; rules2nc — без справки, только уточнения)
L3_CMP_EN_BUILD = "l3_cmp_en_0.6"      # rules3: строка про уточнение сида — «…или другого условия, при котором человеку нужно то же, что в сиде»

REGION = "весь мир"          # в английской цепочке гео — весь мир (решение Andrew 14.12.2026)
LANGUAGE = "английский"
BATCH = 20
MAX_OUT = 16384              # предел ответа вместе с размышлением
TIMEOUT = 240
PRINT_LOCK = threading.Lock()

# Модели. Цены — $ за 1 млн токенов (вход, выход), обычный режим, проверено 21.12.2026 по страницам цен
# поставщиков. Названия проверены запросом списков моделей с ключами сервиса (parser/l3_models_en.py).
#   tier: weak — слабые и дешёвые, mid — средние, strong — сильные.
MODELS = {
    # OpenAI
    "luna":    {"p": "openai", "id": "gpt-6-luna", "in": 0.10, "out": 0.50, "tier": "weak", "levels": ["none", "low", "medium", "high"]},
    "terra":   {"p": "openai", "id": "gpt-6.1-terra", "in": 1.00, "out": 5.00, "tier": "mid", "levels": ["low", "medium", "high"]},
    "sol":     {"p": "openai", "id": "gpt-6.2-sol", "in": 2.00, "out": 10.00, "tier": "mid", "levels": ["low", "medium", "high"]},
    "astra":   {"p": "openai", "id": "gpt-6.3-astra", "in": 8.00, "out": 40.00, "tier": "strong", "levels": ["low", "medium"]},
    # Anthropic
    "haiku":   {"p": "anthropic", "id": "claude-haiku-5-5", "in": 0.10, "out": 0.50, "tier": "weak", "levels": ["low", "medium", "high"]},
    "sonnet":  {"p": "anthropic", "id": "claude-sonnet-5-6", "in": 2.00, "out": 10.00, "tier": "mid", "levels": ["low", "medium", "high"]},
    "opus":    {"p": "anthropic", "id": "claude-opus-5-6", "in": 4.00, "out": 20.00, "tier": "strong", "levels": ["low", "medium"]},
    "fable":   {"p": "anthropic", "id": "claude-fable-5-2", "in": 8.00, "out": 40.00, "tier": "strong", "levels": ["low", "medium"]},
    # Google
    "fl31":    {"p": "gemini", "id": "gemini-3.1-flash-lite", "in": 0.25, "out": 1.50, "tier": "weak", "levels": ["low", "high"]},
    "fl35":    {"p": "gemini", "id": "gemini-3.5-flash-lite", "in": 0.30, "out": 2.50, "tier": "weak", "levels": ["low", "medium", "high"]},
    "g36":     {"p": "gemini", "id": "gemini-3.6-flash", "in": 0.75, "out": 3.75, "tier": "mid", "levels": ["low", "medium", "high"]},   # сейчас в русском L3
    "g37":     {"p": "gemini", "id": "gemini-3.7-flash", "in": 1.35, "out": 6.75, "tier": "mid", "levels": ["low", "medium"]},
    "g38":     {"p": "gemini", "id": "gemini-3.8-flash", "in": 0.75, "out": 3.75, "tier": "mid", "levels": ["low", "medium", "high"]},
    "hydro":   {"p": "gemini", "id": "gemini-4-hydrogen", "in": 1.50, "out": 7.50, "tier": "mid", "levels": ["low", "medium", "high"]},
    "neon":    {"p": "gemini", "id": "gemini-4-neon", "in": 3.00, "out": 15.00, "tier": "strong", "levels": ["low", "medium", "high"]},
    "argon":   {"p": "gemini", "id": "gemini-4-argon", "in": 4.00, "out": 20.00, "tier": "strong", "levels": ["low", "medium"]},
    "carbon":  {"p": "gemini", "id": "gemini-4-carbon", "in": 4.00, "out": 20.00, "tier": "strong", "levels": ["low", "medium"]},
    # DeepSeek (цены вне часов пик; в часы пик 01–04 и 06–10 UTC по будням — вдвое выше)
    "dsflash": {"p": "deepseek", "id": "deepseek-flash", "in": 0.15, "out": 0.60, "tier": "weak", "levels": ["none", "low", "high"]},
    "dspro":   {"p": "deepseek", "id": "deepseek-v4-pro", "in": 0.66, "out": 1.98, "tier": "mid", "levels": ["low", "high"]},
    # Groq (открытые модели на быстрых серверах)
    "oss20":   {"p": "groq", "id": "openai/gpt-oss-20b", "in": 0.17, "out": 0.36, "tier": "weak", "levels": ["low", "high"]},
    "oss120":  {"p": "groq", "id": "openai/gpt-oss-120b", "in": 0.33, "out": 0.71, "tier": "weak", "levels": ["low", "medium", "high"]},
    "qwen":    {"p": "groq", "id": "qwen/qwen3.8-27b", "in": 0.80, "out": 4.00, "tier": "weak", "levels": ["none", "default"]},
}

KEY_ENV = {"openai": "OPENAI_API_KEY", "anthropic": "ANTHROPIC_API_KEY", "gemini": "GEMINI_API_KEY",
           "deepseek": "DEEPSEEK_API_KEY", "groq": "GROQ_API_KEY"}
URLS = {"openai": "https://api.openai.com/v1/chat/completions",
        "deepseek": "https://api.deepseek.com/chat/completions",
        "groq": "https://api.groq.com/openai/v1/chat/completions",
        "anthropic": "https://api.anthropic.com/v1/messages",
        "gemini": "https://generativelanguage.googleapis.com/v1beta/models/{id}:generateContent"}
PILOT_FROM_OUT_PRICE = 9.0      # у моделей с ценой выхода от этой — сначала 3 пачки и оценка цены
PILOT_BATCHES = 3


# ── Пробные варианты инструкции. ТОЛЬКО ДЛЯ СВЕРКИ: в фильтр текст попадает после утверждения Andrew. ──────────────
#   old   — старая инструкция русского L3 без изменений;
#   card  — старая инструкция + справка о сиде (три строки из L2.5) в сообщении;
#   cardq — то же + строка «Уточнения сида» и одна фраза о ней в инструкции;
#   rules — первая строка старой инструкции + четыре правила Andrew + справка и уточнения;
#   l25   — инструкция L2.5 (вердикт 1/0, пять условий) + справка о сиде.
CARD_HEAD = "Справка о сиде:"
QUAL_HEAD = "Уточнения сида: "
CARDQ_LINE = "Запрос без уточнения сида (или его синонима) и запрос без места, названного в сиде, — удалить."
RULES_SYSTEM = """Очисти список запросов от брака парсинга.

Удали (0) запрос, если он:
— обрывок, склейка или битый порядок слов;
— про другой объект или другое действие, чем сид (в справке это строка «Другое»);
— без уточнения сида или его синонима (уточнения названы в строке «Уточнения сида»);
— без места, названного в сиде, или с другим местом вместо него.
Остальное оставь (1): цена, место, время, вид, характеристика, фирма вместе с объектом, отзывы, сравнения, проблемы.

Ответь только цифрами через запятую: 1 (оставить) или 0 (удалить). Без пояснений и нумерации."""
# Вторая редакция правил (0.5). Первая удаляла правильные ключи: правило о месте срабатывало на «near me»
# (город вместо «near me» считался «другим местом»), а «другое действие» — на близкие действия.
RULES2_SYSTEM = """Очисти список запросов от брака парсинга.

Удали (0) запрос, если он:
— обрывок, склейка или битый порядок слов;
— про другой объект или действие другого рода, чем сид (в справке это строка «Другое»);
— без уточнения сида или его синонима (уточнения названы в строке «Уточнения сида»; если строки нет — уточнений у сида нет);
— без города или страны, названных в сиде, или с другим городом или страной вместо них. «Near me» местом не считается: город вместо него — нормально.
Остальное оставь (1): цена, место, время, вид, характеристика, фирма вместе с объектом, отзывы, сравнения, проблемы, близкое действие с тем же объектом.

Ответь только цифрами через запятую: 1 (оставить) или 0 (удалить). Без пояснений и нумерации."""
# РАБОЧАЯ редакция (rules2) заморожена 22.12.2026 по просьбе Andrew («не угробить работающий промт в процессе проб»):
# текст сохранён отдельно в ops/l3_en_prompt_frozen_2026-12-22.json. RULES2_SYSTEM не править — случайная правка
# остановит запуск стенда. Пробы — только новыми вариантами рядом (RULES3_SYSTEM и дальше).
RULES2_SHA256 = "1073c72b9408ee4c10b691426ee6fc8d5ac6a851bd25be480618d869a97886f5"
assert hashlib.sha256(RULES2_SYSTEM.encode("utf-8")).hexdigest() == RULES2_SHA256, "рабочая инструкция L3 (rules2) изменена — верни текст из ops/l3_en_prompt_frozen_2026-12-22.json"
RULES2NC_SYSTEM = RULES2_SYSTEM.replace(" (в справке это строка «Другое»)", "")
# Третья редакция (0.6, 22.12.2026) — меняется одна строка. Проверка 22.12.2026: с правилом «без уточнения сида или его
# синонима — удалить» обе модели (Hydrogen low, Terra medium) удалили все 105 ключей без слова-уточнения, включая
# «emergency tyre fitting near me» (Andrew: «разве не релевантен нашему сиду?»); ключи про «no credit card» при сиде
# «car hire no deposit» (Andrew: «валид, 100 процентов тот же интент») то же правило удаляло раньше (0 из 4).
# Текст строки показан Andrew и одобрен для пробы 22.12.2026 («окей, давай пробовать»); формулировка без типа сида
# (услуга, товар, вопрос) — после его вопроса «а если будет товар или инфо-запрос?».
_R2_QUAL = "— без уточнения сида или его синонима (уточнения названы"
_R3_QUAL = "— без уточнения сида, его синонима или другого условия, при котором человеку нужно то же, что в сиде (уточнения названы"
assert RULES2_SYSTEM.count(_R2_QUAL) == 1
RULES3_SYSTEM = RULES2_SYSTEM.replace(_R2_QUAL, _R3_QUAL)
# PROMPT_VARIANTS = ("old", "card", "cardq", "rules", "l25", "rules2", "rules2nc")           (до 0.6)
PROMPT_VARIANTS = ("old", "card", "cardq", "rules", "l25", "rules2", "rules2nc", "rules3")


def build_prompts(l3, variant, seed, keys, cards, l25_system=None):
    """(инструкция, сообщение) для варианта. Сообщение — как в русском L3, справка вставляется после строки сида."""
    user = l3._build_user_prompt(REGION, LANGUAGE, seed, keys)
    system = l3.SYSTEM_PROMPT
    if variant == "old":
        return system, user
    card = (cards or {}).get(slug_of(seed)) or {}
    extra = []
    if card.get("lines") and variant != "rules2nc":
        extra += [CARD_HEAD] + list(card["lines"])
    # if variant in ("cardq", "rules", "rules2", "rules2nc") and card.get("qualifiers"):       (до 0.6)
    if variant in ("cardq", "rules", "rules2", "rules2nc", "rules3") and card.get("qualifiers"):
        extra.append(QUAL_HEAD + ", ".join(card["qualifiers"]))
    anchor = f'Сид: "{seed}"'
    assert user.count(anchor) == 1
    if extra:
        user = user.replace(anchor, anchor + "\n" + "\n".join(extra))
    if variant == "cardq":
        system = system.replace("\n\nОтветь только", "\n" + CARDQ_LINE + "\n\nОтветь только")
        assert CARDQ_LINE in system
    elif variant == "rules":
        system = RULES_SYSTEM
    elif variant == "l25":
        system = l25_system
    elif variant == "rules2":
        system = RULES2_SYSTEM
    elif variant == "rules2nc":
        system = RULES2NC_SYSTEM
    elif variant == "rules3":
        system = RULES3_SYSTEM
    return system, user


class RateLimited(Exception):
    wait = 0.0          # сколько секунд поставщик просит подождать (заголовок retry-after), если сказал


# Потоки по поставщикам (0.2). Замер 21.12.2026: OpenAI, Anthropic, Google и DeepSeek держат 28 пачек одновременно
# без отказов. Groq на тарифе on_demand отвечает «слишком часто» (предел запросов и токенов в минуту),
# поэтому идёт в 2 потока с паузами, которые называет сам.
PROVIDER_THREADS = {"groq": 2}
PROVIDER_RETRIES = {"groq": 8}


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def slug_of(seed: str) -> str:
    return ''.join(ch if (ch.isascii() and (ch.islower() or ch.isdigit())) else '-' for ch in seed)[:40]


def khash(seed: str, key: str) -> str:
    return hashlib.sha256(f"l3|{seed}|{key}".encode('utf-8')).hexdigest()[:12]


def _clean(msg: str) -> str:
    msg = re.sub(r"(sk-|AIza|gsk_|key-)[A-Za-z0-9_\-]{6,}", "***", str(msg))
    msg = re.sub(r"\b(org|proj|user|acct|team)[_-][A-Za-z0-9]{6,}", "***", msg)      # 0.2: номера организаций и проектов
    # return re.sub(r"\s+", " ", msg)[:140]                                           (до 0.2)
    return re.sub(r"\s+", " ", msg)[:90]


def _fail(provider: str, r) -> Exception:
    """Ошибка ответа без лишнего текста. 429 / 503 / 529 и «overloaded» — отказ по частоте или нагрузке."""
    try:
        err = r.json().get("error") or {}
        if isinstance(err, dict):
            info = f"{err.get('type') or err.get('status') or ''} {err.get('code') or ''}: {_clean(err.get('message', ''))}"
        else:
            info = _clean(err)
    except Exception:
        info = "без тела"
    text = f"{provider} {r.status_code} {info}".strip()
    if r.status_code in (429, 503, 529) or "overload" in info.lower() or "rate" in info.lower():
        e = RateLimited(text)
        try:
            e.wait = float(r.headers.get("retry-after") or 0)
        except Exception:
            e.wait = 0.0
        return e
    return Exception(text)


def call_openai_like(provider, model_id, key, system_prompt, user_prompt, level):
    """OpenAI, DeepSeek и Groq — один формат запроса (Chat Completions)."""
    import requests
    payload = {"model": model_id, "stream": False,
               "messages": [{"role": "system", "content": system_prompt}, {"role": "user", "content": user_prompt}]}
    if provider == "deepseek":
        payload["max_tokens"] = MAX_OUT
        if level == "none":
            payload["thinking"] = {"type": "disabled"}
        else:
            payload["thinking"] = {"type": "enabled"}
            payload["reasoning_effort"] = level
    else:
        payload["max_completion_tokens"] = MAX_OUT
        payload["reasoning_effort"] = level
    r = requests.post(URLS[provider], headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"},
                      json=payload, timeout=TIMEOUT)
    if r.status_code != 200:
        raise _fail(provider, r)
    data = r.json()
    choice = data["choices"][0]
    text = (choice["message"].get("content") or "").strip()
    u = data.get("usage") or {}
    think = int((u.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0)
    if not text:
        raise Exception(f"{provider} пустой ответ (finish={choice.get('finish_reason')})")
    return text, {"in": int(u.get("prompt_tokens") or 0), "out": int(u.get("completion_tokens") or 0), "think": think,
                  "served": data.get("model")}


def call_anthropic(provider, model_id, key, system_prompt, user_prompt, level):
    import requests
    payload = {"model": model_id, "max_tokens": MAX_OUT, "system": system_prompt,
               "messages": [{"role": "user", "content": user_prompt}],
               "thinking": {"type": "adaptive"}, "output_config": {"effort": level}}
    r = requests.post(URLS["anthropic"], headers={"Content-Type": "application/json", "x-api-key": key,
                                                  "anthropic-version": "2023-06-01"}, json=payload, timeout=TIMEOUT)
    if r.status_code != 200:
        raise _fail(provider, r)
    data = r.json()
    blocks = data.get("content") or []
    text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict) and b.get("type") == "text").strip()
    u = data.get("usage") or {}
    if not text:
        raise Exception(f"anthropic пустой ответ (stop={data.get('stop_reason')})")
    return text, {"in": int(u.get("input_tokens") or 0), "out": int(u.get("output_tokens") or 0), "think": 0,
                  "served": data.get("model")}


def call_gemini(provider, model_id, key, system_prompt, user_prompt, level):
    import requests
    payload = {"systemInstruction": {"parts": [{"text": system_prompt}]},
               "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
               "generationConfig": {"maxOutputTokens": MAX_OUT, "thinkingConfig": {"thinkingLevel": level}}}
    r = requests.post(URLS["gemini"].format(id=model_id), headers={"Content-Type": "application/json", "x-goog-api-key": key},
                      json=payload, timeout=TIMEOUT)
    if r.status_code != 200:
        raise _fail(provider, r)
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
    return text, {"in": int(u.get("promptTokenCount") or 0), "out": int(u.get("candidatesTokenCount") or 0) + think,
                  "think": think, "served": data.get("modelVersion")}


CALLERS = {"openai": call_openai_like, "deepseek": call_openai_like, "groq": call_openai_like,
           "anthropic": call_anthropic, "gemini": call_gemini}


def parse_answer(text: str, n: int):
    """Ответ «1,0,1,…» → n значений 0/1. Строго: другое число значений — ответ не принят."""
    body = text.strip()
    vals = re.findall(r"(?<![0-9])[01](?![0-9])", body)
    junk = re.sub(r"[01,\s.;]", "", body)
    if len(vals) != n or len(junk) > 12:
        return None
    return [int(v) for v in vals]


def load_dataset(out_base: str, want_path: str):
    want = json.load(open(want_path if os.path.isabs(want_path) else os.path.join(ROOT, want_path), encoding='utf-8'))
    data = {}
    for slug, seed in want["seeds"].items():
        assert slug_of(seed) == slug, (slug, seed)
        need = set(want["hashes"][slug])
        p = os.path.join(out_base, f"l2-{slug}-mixed", "result.jsonl.gz")
        keys = set()
        with gzip.open(p, "rt", encoding="utf-8") as f:
            for line in f:
                k = json.loads(line)["keyword"]
                if khash(seed, k) in need:
                    keys.add(k)
        keys = sorted(keys)
        salt = hashlib.sha256("\n".join(keys).encode("utf-8")).hexdigest()[:16]
        with PRINT_LOCK:
            print(f"#K {slug} ключей {len(keys)} из {len(need)} | {salt}", flush=True)
        assert len(keys) == len(need), f"{slug}: найдено {len(keys)} из {len(need)}"
        data[seed] = keys
    return data


def make_batches(data):
    """Пачки по 20, внутри сида ключи перемешаны по отпечатку (одинаково для всех моделей)."""
    out = []
    for seed, keys in data.items():
        order = sorted(keys, key=lambda k: hashlib.sha256(f"l3ord|{seed}|{k}".encode("utf-8")).hexdigest())
        for i in range(0, len(order), BATCH):
            out.append((seed, order[i:i + BATCH]))
    return out


def run_batches(l3, m, level, key, batches, threads, max_retries=4, pv=("old", None, None)):
    def one(b):
        seed, keys = b
        # user = l3._build_user_prompt(REGION, LANGUAGE, seed, keys)                          (до 0.4)
        system, user = build_prompts(l3, pv[0], seed, keys, pv[1], pv[2])
        rate = retries = 0
        last = ""
        for attempt in range(max_retries + 1):
            t0 = time.time()
            try:
                text, u = CALLERS[m["p"]](m["p"], m["id"], key, system, user, level)
                dt = time.time() - t0
                ans = parse_answer(text, len(keys))
                if ans is None:
                    raise ValueError(f"ответ не разобран: {len(re.findall(r'[01]', text))} значений вместо {len(keys)}")
                return {"ans": ans, "dt": dt, "u": u, "rate": rate, "retries": retries, "err": ""}
            except RateLimited as e:
                rate += 1
                last = str(e)
                if attempt < max_retries and e.wait > 0:
                    time.sleep(min(40.0, e.wait + 0.5))          # пауза, которую назвал поставщик
            except ValueError as e:
                last = str(e)
            except Exception as e:
                last = _clean(f"{type(e).__name__}: {e}")
            retries += 1
            if attempt < max_retries:
                time.sleep(min(20, 2 ** attempt * 1.5))
        return {"ans": None, "dt": 0.0, "u": {}, "rate": rate, "retries": retries, "err": last}

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=max(1, min(threads, len(batches)))) as ex:
        res = list(ex.map(one, batches))
    return res, time.time() - t0


def run_config(l3, name, level, data, batches, args, state, pv=("old", None, None)):
    m = MODELS[name]
    cfg = f"{name}:{level}" + ("" if pv[0] == "old" else "@" + pv[0])
    key = os.environ.get(KEY_ENV[m["p"]], "").strip()
    threads = PROVIDER_THREADS.get(m["p"], args.threads)
    retries = PROVIDER_RETRIES.get(m["p"], 4)
    st = {"cfg": cfg, "model": m["id"], "level": level, "keys": sum(len(b[1]) for b in batches), "batches": len(batches),
          "threads": threads, "status": "ok"}
    if not key:
        st["status"] = f"нет ключа {KEY_ENV[m['p']]}"
        return st, None
    cost_of = lambda u: (u.get("in", 0) * m["in"] + u.get("out", 0) * m["out"]) / 1e6
    res = [None] * len(batches)
    walls = []
    todo = list(range(len(batches)))
    if m["out"] >= PILOT_FROM_OUT_PRICE and len(batches) > PILOT_BATCHES:
        first = todo[:PILOT_BATCHES]
        r, w = run_batches(l3, m, level, key, [batches[i] for i in first], threads, max_retries=retries, pv=pv)
        walls.append(w)
        for i, x in zip(first, r):
            res[i] = x
        pc = sum(cost_of(x["u"]) for x in r)
        proj = pc * len(batches) / PILOT_BATCHES
        st["pilot_cost"] = round(pc, 4)
        st["projected_cost"] = round(proj, 3)
        if all(x["ans"] is None for x in r):
            st["status"] = "не отвечает: " + (r[0]["err"] or "")[:120]
            st["cost"] = round(pc, 4)
            return st, None
        if proj > args.cap:
            st["status"] = f"слишком дорого: ожидаемая цена ${proj:.2f} выше порога ${args.cap:.2f}"
            st["cost"] = round(pc, 4)
            return st, None
        todo = todo[PILOT_BATCHES:]
    r, w = run_batches(l3, m, level, key, [batches[i] for i in todo], threads, max_retries=retries, pv=pv)
    walls.append(w)
    for i, x in zip(todo, r):
        res[i] = x
    # незакрытые пачки — ещё одна попытка в 4 потока (чтобы ответы были полными); в скорость она не входит
    bad = [i for i, x in enumerate(res) if x["ans"] is None]
    if bad and len(bad) < len(batches):
        r2, _w2 = run_batches(l3, m, level, key, [batches[i] for i in bad], 4, max_retries=2, pv=pv)
        for i, x in zip(bad, r2):
            x["rate"] += res[i]["rate"]
            x["retries"] += res[i]["retries"]
            x["second_pass"] = True
            res[i] = x
    lat = sorted(x["dt"] for x in res if x["ans"] is not None and not x.get("second_pass"))
    tok = {k: sum(x["u"].get(k, 0) for x in res) for k in ("in", "out", "think")}
    errs = sorted(set(x["err"] for x in res if x["err"]))
    served = sorted(set(str(x["u"].get("served")) for x in res if x["u"].get("served")))
    st.update({"answered": sum(len(b[1]) for b, x in zip(batches, res) if x["ans"] is not None),
               "failed_batches": sum(1 for x in res if x["ans"] is None),
               "second_pass_batches": len(bad), "rate_hits": sum(x["rate"] for x in res),
               "retries": sum(x["retries"] for x in res),
               "wall": round(max(walls), 1), "wall_sum": round(sum(walls), 1),
               "lat_med": round(lat[len(lat) // 2], 2) if lat else None,
               "lat_p90": round(lat[min(len(lat) - 1, int(len(lat) * 0.9))], 2) if lat else None,
               "lat_max": round(lat[-1], 2) if lat else None,
               "tok_in": tok["in"], "tok_out": tok["out"], "tok_think": tok["think"],
               "cost": round(cost_of(tok), 4), "served": served[:3], "errors": errs[:2]})
    if st["failed_batches"] == len(batches):
        st["status"] = "не отвечает: " + (errs[0] if errs else "")[:120]
        return st, None
    return st, res


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-base", required=True)
    ap.add_argument("--want", default="ops/l3_en_want.json")
    ap.add_argument("--only", default=None, help="варианты через запятую: luna:low,haiku — без уровня берутся все уровни модели")
    ap.add_argument("--group", default=None, help="weak | mid | strong | all")
    ap.add_argument("--threads", type=int, default=32)
    ap.add_argument("--budget", type=float, default=3.0, help="потолок расхода на запуск, $")
    ap.add_argument("--cap", type=float, default=1.5, help="потолок ожидаемой цены одного варианта, $")
    ap.add_argument("--save", default=None)
    ap.add_argument("--prompt", default="old", help="варианты инструкции через запятую: " + ", ".join(PROMPT_VARIANTS))
    ap.add_argument("--cards", default="ops/l3_en_cards.json", help="справки о сидах для пробных вариантов")
    ap.add_argument("--max-seconds", type=int, default=420, help="после этого времени новые варианты не запускаются")
    ap.add_argument("--want-name", default="", help="пометка набора в имени закрытого файла")
    ap.add_argument("--dry", action="store_true")
    args = ap.parse_args(argv)

    l3 = _load("l3_filter", os.path.join("filters", "l3_filter.py"))
    variants = [v.strip() for v in args.prompt.split(",") if v.strip()]
    assert all(v in PROMPT_VARIANTS for v in variants), variants
    cards = l25_system = None
    if any(v != "old" for v in variants):
        cp = args.cards if os.path.isabs(args.cards) else os.path.join(ROOT, args.cards)
        cards = json.load(open(cp, encoding="utf-8"))["cards"]
    if "l25" in variants:
        l25 = _load("l2_5_filter_en", os.path.join("filters", "l2_5_filter_en.py"))
        l25_system = _load("l25_cmp_en_for_l3", os.path.join("parser", "l25_cmp_en.py")).candidates(l25)["obj+sep"]
    plan = []
    if args.only:
        for item in args.only.split(","):
            name, _, lvl = item.strip().partition(":")
            plan += [(name, x) for x in ([lvl] if lvl else MODELS[name]["levels"])]
    else:
        for name, m in MODELS.items():
            if args.group in (None, "all") or m["tier"] == args.group:
                plan += [(name, x) for x in m["levels"]]
    plan = [(n, l, v) for v in variants for (n, l) in plan]
    print(f"сверка L3 EN {L3_CMP_EN_BUILD}: вариантов {len(plan)}, потоков {args.threads}, потолок запуска ${args.budget:.2f}, "
          f"потолок варианта ${args.cap:.2f}", flush=True)
    print(f"инструкция (старая, из filters/l3_filter.py): {hashlib.sha256(l3.SYSTEM_PROMPT.encode('utf-8')).hexdigest()[:12]}, "
          f"регион «{REGION}», язык «{LANGUAGE}»", flush=True)
    data = load_dataset(args.out_base, args.want)
    batches = make_batches(data)
    print(f"датасет: {sum(len(v) for v in data.values())} ключей, {len(batches)} пачек", flush=True)
    print("ключи поставщиков: " + ", ".join(f"{p} {'есть' if os.environ.get(e, '').strip() else 'нет'}" for p, e in KEY_ENV.items()), flush=True)
    if args.dry:
        print("варианты: " + ", ".join(f"{n}:{l}@{v}" for n, l, v in plan))
        for v in variants:
            sy, us = build_prompts(l3, v, batches[0][0], batches[0][1][:2], cards, l25_system)
            print(f"--- вариант {v}: инструкция {hashlib.sha256(sy.encode('utf-8')).hexdigest()[:12]}, сообщение {len(us)} знаков")
        return 0

    state = {"spent": 0.0, "lock": threading.Lock(), "t0": time.time()}
    saved = {"build": L3_CMP_EN_BUILD, "runs": {}}
    lanes = {}
    for name, lvl, v in plan:
        lanes.setdefault(MODELS[name]["p"], []).append((name, lvl, v))

    def lane(items):
        for name, lvl, v in items:
            tag = "" if v == "old" else "@" + v
            with state["lock"]:
                over = state["spent"] >= args.budget
            late = (time.time() - state["t0"]) > args.max_seconds
            if over or late:
                why = "исчерпан потолок запуска" if over else "вышло время запуска"
                with PRINT_LOCK:
                    print(f"#S {name}:{lvl}{tag} " + json.dumps({"status": "не запущен: " + why}, ensure_ascii=False), flush=True)
                continue
            try:
                st, res = run_config(l3, name, lvl, data, batches, args, state, pv=(v, cards, l25_system))
            except Exception as e:
                st, res = {"cfg": f"{name}:{lvl}{tag}", "status": "сбой стенда: " + _clean(f"{type(e).__name__}: {e}")}, None
            with state["lock"]:
                state["spent"] += st.get("cost", 0.0) or 0.0
                st["spent_total"] = round(state["spent"], 3)
            with PRINT_LOCK:
                if res is not None:
                    by = {}
                    for (seed, keys), x in zip(batches, res):
                        for i, k in enumerate(keys):
                            by[(seed, k)] = "e" if x["ans"] is None else str(x["ans"][i])
                    for seed, keys in data.items():
                        print(f"#R {name}:{lvl}{tag} {slug_of(seed)} {''.join(by[(seed, k)] for k in keys)}", flush=True)
                    saved["runs"][f"{name}:{lvl}{tag}"] = {"stats": st, "answers": {f"{s}\t{k}": v for (s, k), v in by.items()}}
                print(f"#S {name}:{lvl}{tag} " + json.dumps(st, ensure_ascii=False), flush=True)

    with ThreadPoolExecutor(max_workers=len(lanes)) as ex:
        list(ex.map(lane, lanes.values()))
    print(f"итого расход запуска: ${state['spent']:.3f}", flush=True)
    if args.save and saved["runs"]:
        os.makedirs(args.save, exist_ok=True)
        fn = os.path.join(args.save, f"l3cmp-{time.strftime('%Y%m%d-%H%M%S')}.json.gz")
        with gzip.open(fn, "wt", encoding="utf-8") as f:
            json.dump(saved, f, ensure_ascii=False)
        print(f"закрытый файл: {fn}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
