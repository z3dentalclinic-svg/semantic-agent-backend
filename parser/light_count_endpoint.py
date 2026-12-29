"""
Light Count v0.1 — /api/light-search-count (Andrew 29.12.2026: «сделай вывод лайт серч отдельным апи и посчитай запросы»).

Делает тот же сбор сырья, что /api/light-search: тот же автоисправитель сида, те же три парсера
(суффикс, префикс, инфикс) с теми же параметрами, параллельно. Фильтры не запускаются, платных моделей нет.
Отдаёт только счёт:
  http_requests           сколько HTTP-запросов реально ушло из этого вызова — считается на уровне httpx
                          (каждая отправка, включая повторы), по адресам; от учёта самих парсеров не зависит;
  http_requests_process   все HTTP-запросы процесса за время вызова (контроль: если в это же время
                          не шёл другой прогон, число совпадает с http_requests);
  parsers                 счётчики и трассы самих парсеров: запросов, с ответом, пустых, сколько подсказок
                          вернулось всего и сколько из них разных;
  total                   то же вместе + число сырых ключей после склейки (как поле count у /api/light-search).

/api/light-search, парсеры, карты и фильтры этим файлом не меняются. Счётчик httpx ставится только на время
вызова и снимается сразу после него; одновременно идёт не больше одного такого вызова.
"""
import asyncio
import collections
import contextvars
import time

import httpx
from fastapi import FastAPI, Query

LIGHT_COUNT_BUILD = "light_count_0.1"

_CTX: contextvars.ContextVar = contextvars.ContextVar("light_count_box", default=None)
_LOCK = asyncio.Lock()
_PROC = None            # счётчик всех отправок процесса на время вызова (None — счёт выключен)


def _host(request) -> str:
    try:
        return str(request.url.host or "?")
    except Exception:  # noqa: BLE001
        return "?"


def _get(t, name, default=None):
    """Поле строки трассы: строка может быть словарём или объектом."""
    if isinstance(t, dict):
        return t.get(name, default)
    return getattr(t, name, default)


def _parser_stats(res):
    """→ (счётчики одного парсера, множество его разных подсказок). Сами ключи наружу не отдаются."""
    if res is None or isinstance(res, Exception):
        return {"error": type(res).__name__ if res is not None else "нет результата"}, set()
    trace = getattr(res, "trace", None) or []
    sent = [t for t in trace if not str(_get(t, "status", "") or "").startswith("blocked")]
    got, uniq = 0, set()
    hist = collections.Counter()
    for t in sent:
        r = _get(t, "results", None) or []
        got += len(r)
        n = len(r)
        hist["0" if n == 0 else "1-4" if n <= 4 else "5-9" if n <= 9 else "10" if n == 10 else "11+"] += 1
        for x in r:
            if isinstance(x, str):
                uniq.add(x.lower().strip())
    kws = getattr(res, "all_keywords", None) or []
    out = {
        "total_queries": getattr(res, "total_queries", None),       # счётчик самого парсера
        "trace_rows": len(trace),
        "sent_rows": len(sent),                                       # строк трассы без заблокированных до отправки
        "with_results": sum(1 for t in sent if (_get(t, "results", None) or [])),
        "empty": sum(1 for t in sent if not (_get(t, "results", None) or [])),
        "suggestions_returned": got,
        "unique_suggestions": len(uniq),
        "keywords": len(kws),
        "requests_by_suggestions": dict(hist),
    }
    return out, uniq


def register_light_count_endpoint(app: FastAPI, light_parser, get_suffix_parser, get_prefix_parser, get_infix_parser):
    """Подключает /api/light-search-count. light_parser — объект parser из main.py (язык сида и автоисправитель)."""

    @app.get("/api/light-search-count")
    async def light_search_count_endpoint(
        seed: str = Query(..., description="Базовый запрос"),
        country: str = Query("ua", description="Код страны"),
        language: str = Query("auto", description="Язык"),
        use_numbers: bool = Query(False, description="Добавить цифры"),
        parallel_limit: int = Query(5, description="Параллельных запросов (suffix)"),
        operator: str = Query("купить", description="Оператор для prefix парсера"),
    ):
        """Счёт запросов прямого поиска: те же три парсера, что в /api/light-search, без фильтров."""
        global _PROC
        seed_in = seed
        async with _LOCK:
            box = {"http": collections.Counter()}
            proc = collections.Counter()
            orig_send = httpx.AsyncClient.send

            async def counting_send(self, request, *args, **kwargs):
                h = _host(request)
                p = _PROC
                if p is not None:
                    p[h] += 1
                b = _CTX.get()
                if b is not None:
                    b["http"][h] += 1
                return await orig_send(self, request, *args, **kwargs)

            token = _CTX.set(box)
            _PROC = proc
            httpx.AsyncClient.send = counting_send
            start_time = time.time()
            try:
                # ── дальше — те же шаги, что в light_search_endpoint (main.py), до склейки ключей ──
                if language == "auto":
                    language = light_parser.detect_seed_language(seed)
                correction = await light_parser.autocorrect_text(seed, language)
                if correction.get("has_errors"):
                    seed = correction["corrected"]
                sp = get_suffix_parser()
                pp = get_prefix_parser()
                ip = get_infix_parser()
                suffix_res, prefix_res, infix_res = await asyncio.gather(
                    sp.parse(seed=seed, country=country, language=language,
                             parallel_limit=parallel_limit, include_numbers=use_numbers),
                    pp.parse(seed=seed, operator=operator, country=country, language=language),
                    ip.parse(seed=seed, country=country, language=language),
                    return_exceptions=True,
                )
            finally:
                httpx.AsyncClient.send = orig_send
                _PROC = None
                _CTX.reset(token)
            elapsed = time.time() - start_time

        # ── склейка ключей — как в light_search_endpoint: без повторов, по нижнему регистру ──
        combined = set()
        if not isinstance(suffix_res, Exception) and suffix_res is not None:
            for kw_data in (suffix_res.all_keywords or []):
                kw = kw_data.get("keyword", "")
                if kw:
                    combined.add(kw.lower().strip())
        if not isinstance(prefix_res, Exception) and prefix_res is not None:
            for kw in (prefix_res.all_keywords or {}):
                combined.add(kw.lower().strip())
        if not isinstance(infix_res, Exception) and infix_res is not None:
            for kw in (infix_res.all_keywords or {}):
                combined.add(kw.lower().strip())

        parsers, uniq_all = {}, set()
        for name, res in (("suffix", suffix_res), ("prefix", prefix_res), ("infix", infix_res)):
            parsers[name], u = _parser_stats(res)
            uniq_all |= u
        http_total = sum(box["http"].values())
        google = sum(v for h, v in box["http"].items() if "google" in h)
        num = lambda k: sum((p.get(k) or 0) for p in parsers.values() if isinstance(p.get(k), int))
        return {
            "method": "light-search-count",
            "build": LIGHT_COUNT_BUILD,
            "seed": seed_in,
            "seed_sent": seed,
            "country": country,
            "language": language,
            "elapsed_time": round(elapsed, 2),
            "http_requests": {"total": http_total, "google": google, "by_host": dict(box["http"].most_common())},
            "http_requests_process": {"total": sum(proc.values()), "by_host": dict(proc.most_common())},
            "parsers": parsers,
            "total": {
                "parser_queries": num("total_queries"),
                "sent_rows": num("sent_rows"),
                "suggestions_returned": num("suggestions_returned"),
                "unique_suggestions": len(uniq_all),
                "keywords_merged": len(combined),                      # сырые ключи, как count у /api/light-search
                "suggestions_per_request": round(num("suggestions_returned") / http_total, 2) if http_total else None,
                "requests_per_merged_keyword": round(http_total / len(combined), 2) if combined else None,
            },
        }
