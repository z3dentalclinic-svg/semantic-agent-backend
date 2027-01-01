"""
Missed Map EN endpoint v0.1 — запуск парсера упущенных ключей суффикса и префикса (missed_parser_en.py).

Копия infix_endpoint_en.py сборки infix_endpoint_en_0.1 (исходный файл не изменён). Отличия помечены
[MISSED]; заменённый код закомментирован.

Подключение в main.py (после register_infix_en_endpoint; маршруты суффикса, префикса и инфикса не затрагиваются):
    from parser.missed_endpoint_en import register_missed_en_endpoint
    register_missed_en_endpoint(app)

Маршруты — те же, что у суффикса, префикса и инфикса, под своим именем:
  GET /missed-en                               стенд static/missed_en.html
  GET /api/missed-map-en?seed=…                запустить один прогон
  GET /api/missed-map-en/status | /digest | /trace | /file | /analysis | /probe | /map
  GET /api/missed-map-en/batch?seeds=a|b|c     очередь сидов (prior=<batch_id> — продолжить прежнюю)
  GET /api/missed-map-en/batch/status | /batch/stop

[MISSED] Что отличается от инфиксного эндпоинта:
  1. СВОЯ ПАПКА ПРОГОНОВ. Переменная окружения MISSED_EN_RUNS_DIR; иначе /var/data/missed_en_runs;
     если /var/data нет — папка missed_en_runs рядом с проектом. Если она совпадает с папкой суффикса,
     префикса или инфикса, лежит внутри неё или содержит её — эндпоинт отказывается работать (ошибка).
  2. ОДИН ПУЛ АДРЕСОВ. Перед запуском прогона, очереди и проверки пула смотрится, не идёт ли прогон или
     очередь EN-суффикса, EN-префикса или EN-инфикса (их модули только читаются). Идёт — ответ busy.
     Эндпоинты суффикса, префикса и инфикса об этом парсере не знают: во время его прогона их не запускать.
  3. Флагов пробного сида инфикса (include_trigrams, include_bigram_conn) нет. Блоки «человеческая сессия»
     и мобильный по умолчанию выключены и у одиночного запуска, и у очереди: у карты их нет.
  4. Сид без сломанных вариантов, которых не было в картах суффикса и префикса, — отказ с понятным
     сообщением до создания папки прогона. Сид из одного слова принимается (у слова есть поломки).
  5. Темп — как в инфиксе: 0,35–0,40 с; 23 чувствительных адреса 0,55–0,60 с; остановка при сбоях выше
     3 %; ускорение отключено.

──────────────────────────────────────────────────────────────────────
ИСХОДНЫЙ ЗАГОЛОВОК infix_endpoint_en.py:
Infix Map EN endpoint v0.1 — запуск английского инфикс-парсера (infix_parser_en.py).

Копия prefix_endpoint_en.py сборки prefix_endpoint_en_0.1 (исходный файл не изменён). Отличия помечены
[INFIX]; заменённый код закомментирован.

Подключение в main.py (рядом с register_prefix_en_endpoint; маршруты суффикса и префикса не затрагиваются):
    from parser.infix_endpoint_en import register_infix_en_endpoint
    register_infix_en_endpoint(app)

Маршруты — те же, что у суффикса и префикса, под своим именем:
  GET /infix-en                               стенд static/infix_en.html
  GET /api/infix-map-en?seed=…                запустить один прогон
  GET /api/infix-map-en/status | /digest | /trace | /file | /analysis | /probe | /map
  GET /api/infix-map-en/batch?seeds=a|b|c     очередь сидов (prior=<batch_id> — продолжить прежнюю)
  GET /api/infix-map-en/batch/status | /batch/stop

[INFIX] Что отличается от префиксного эндпоинта:
  1. СВОЯ ПАПКА ПРОГОНОВ. Переменная окружения INFIX_EN_RUNS_DIR; иначе /var/data/infix_en_runs;
     если /var/data нет — папка infix_en_runs рядом с проектом. Если папка инфикса совпадает с папкой
     суффикса или префикса, лежит внутри неё или содержит её — эндпоинт отказывается работать (ошибка):
     сырьё суффикса и префикса существует в одной копии.
  2. ОДИН ПУЛ АДРЕСОВ. Перед запуском прогона, очереди и проверки пула смотрится, не идёт ли прогон или
     очередь EN-суффикса или EN-префикса (их модули только читаются). Идёт — ответ busy, запуска нет;
     очередь инфикса между сидами ждёт, пока пул освободится. Эндпоинты суффикса и префикса об инфиксе
     не знают: во время прогона инфикса их не запускать.
  3. ФЛАГИ ПРОБНОГО СИДА. include_trigrams и include_bigram_conn (решение Andrew 07.12.2026, 22:22:
     триграммы и «биграмма + связка» — только на первом сиде iphone repair). По умолчанию выключены и у
     одиночного запуска, и у очереди; у очереди действуют на все её сиды. Пробный сид — очередь из одного
     сида с флагами; остальные 16 — новая очередь с prior, флаги по решению Andrew.
  4. СИД ИЗ ОДНОГО СЛОВА — отказ с понятным сообщением до создания папки прогона (у инфикса нет мест
     вставки); в очереди такой сид не принимается.
  5. ПРОБА МЕСТ ВСТАВКИ. Живые и мёртвые места — в сводке прогона (digest.probe), в попытке очереди
     (live_gaps, dead_gaps) и в снимке идущего прогона. Выборка из трейса умеет фильтр gap (номер места).
  6. Темп — как в префиксе: 0,35–0,40 с; 23 чувствительных адреса 0,55–0,60 с; остановка при сбоях выше
     3 %; ступени быстрее 0,35 и ускорение отключены. Общая карта и проверка урезанных карт отключены.
     Анализ связок по прогону (suffix_analysis_en читает только трейс) считается как справка.

──────────────────────────────────────────────────────────────────────
ИСХОДНЫЙ ЗАГОЛОВОК prefix_endpoint_en.py:

Prefix Map EN endpoint v0.1 — запуск английского префикс-парсера (prefix_parser_en.py).

Копия suffix_endpoint_en.py сборки suffix_endpoint_en_0.8 (исходный файл не изменён; решение Andrew
06.12.2026: «делаем отдельным файлом»). Отличия помечены [PREFIX]; заменённый код закомментирован.

Подключение в main.py (рядом с register_suffix_en_endpoint; суффиксные маршруты не затрагиваются):
    from parser.prefix_endpoint_en import register_prefix_en_endpoint
    register_prefix_en_endpoint(app)

Маршруты — те же, что у суффикса, под своим именем:
  GET /prefix-en                              стенд static/prefix_en.html
  GET /api/prefix-map-en?seed=…               запустить один прогон
  GET /api/prefix-map-en/status | /digest | /trace | /file | /analysis | /probe | /map
  GET /api/prefix-map-en/batch?seeds=a|b|c    очередь сидов (prior=<batch_id> — продолжить прежнюю)
  GET /api/prefix-map-en/batch/status | /batch/stop

[PREFIX] Что отличается от суффиксного эндпоинта:
  1. СВОЯ ПАПКА ПРОГОНОВ. Переменная окружения PREFIX_EN_RUNS_DIR; иначе /var/data/prefix_en_runs;
     если /var/data нет — папка prefix_en_runs рядом с проектом. Файлы прогона, состояние очереди
     (_batch-*.json) и анализ пишутся только туда. Если папка префикса совпадает с папкой суффикса,
     лежит внутри неё или содержит её — эндпоинт отказывается работать (ошибка), чтобы сырьё суффикса
     нельзя было затереть ни при какой настройке.
  2. СВОЁ СОСТОЯНИЕ. Прогоны, очередь и парсер — в переменных этого модуля; с суффиксным модулем
     общих переменных нет.
  3. ОДИН ПУЛ АДРЕСОВ. Перед запуском прогона, очереди и проверки пула смотрится, не идёт ли прогон
     или очередь EN-суффикса (модуль суффикса только читается). Идёт — ответ busy, запуска нет;
     очередь префикса между сидами ждёт, пока суффикс освободит пул. Суффиксный эндпоинт о префиксе
     не знает: суффикс во время прогона префикса не запускать.
  4. ТЕМП — найденный на суффиксе (решение Andrew 06.12.2026, 15:29, и «сделай такие же задержки как
     в суффиксе»): пауза 0,35–0,40 с; у 23 чувствительных адресов 0,55–0,60 с; остановка прогона при
     сбоях выше 3 %. Эти значения стоят по умолчанию и у очереди, и у одиночного запуска со стенда
     (в суффиксе одиночный запуск шёл без них). Ступени быстрее 0,35 и ускорение (accel) отключены:
     «0,20 не использовать», «без ускорения».
  5. Общая карта и проверка урезанных карт (auto_verify) отключены: карты в задаче префикса не строятся.
     Анализ связок по прогону (suffix_analysis_en — он читает только трейс и от парсера не зависит)
     считается как справка: из него берётся число ключей после дедупликации.

──────────────────────────────────────────────────────────────────────
ИСХОДНЫЙ ЗАГОЛОВОК suffix_endpoint_en.py:

Suffix Map EN endpoint v0.3 — запуск английского суффикс-парсера (suffix_parser_en.py).

Подключение в main.py (рядом с register_suffix_endpoint; русский /api/suffix-map не затрагивается):
    from parser.suffix_endpoint_en import register_suffix_en_endpoint
    register_suffix_en_endpoint(app)

Почему не один запрос «спросил — получил ответ», как у /api/suffix-map:
полный прогон — около 180 тысяч запросов к Google, агенты идут по очереди, расчётно это
дольше 15 минут. nginx на сервере обрывает ответ после 900 секунд (ops/setup.sh), поэтому
прогон идёт в фоне, а страница спрашивает состояние.

Маршруты
  GET /api/suffix-map-en?seed=…            запустить прогон → сразу {status: "running", run_id}
                                           уже идёт другой прогон → {status: "busy", run_id идущего}
  GET /api/suffix-map-en/status?run_id=…   состояние: running (со снимком хода) | done (с результатом) | error
                                           run_id не указан → последний прогон
  GET /api/suffix-map-en/file?run_id=…&name=trace
                                           скачать файл прогона (gzip): trace | keywords | request_log |
                                           summary_by_suffix | summary
  GET /api/suffix-map-en/trace?run_id=…    (v0.2) выборка из трейса на сервере: фильтры agent, suffix_type,
                                           structure, status, q (текст в запросе / лейбле / подсказках),
                                           kw (точный ключ в ответе), offset, limit. Трейс целиком в браузер
                                           не грузится — в нём сотни тысяч записей.

v0.3 — стенд с сервера и короткая сводка:
  GET /suffix-en                           страница стенда (static/suffix_en.html) с самого сервера. Нужна, чтобы
                                           стенд открывался по обычному адресу https://…/suffix-en: страницу с диска
                                           (file://) управляемый браузер открыть не может. Вход — как у остальных
                                           страниц сервера: /access/owner-login (cookie владельца).
  GET /api/suffix-map-en/digest?run_id=…   короткая сводка прогона (десятки килобайт вместо мегабайт): агенты,
                                           порядок «по одному», пересечения, лучшие структуры, минимальные наборы
                                           по типам, блоки, здоровье прогона, доля ключей без слов сида.

v0.2 — отчёт по агентам (agents_report в ответе status=done), считается по трейсу при сохранении:
  requests             сколько запросов агент отправил
  keys / coverage_pct  сколько разных ключей он дал и какую долю общего файла ключей это покрывает
  unique / unique_pct  ключи, которые дал ТОЛЬКО этот агент
  productive_requests  сколько его запросов вернули хотя бы один такой ключ
  min_requests         наименьшее число запросов, которыми собираются все его уникальные ключи
                       (жадный подбор: каждый раз берётся запрос, дающий больше всего ещё не собранных)
  by_structure         по структурам: запросов всего, из них с уникальными, уникальных ключей,
                       сколько запросов структуры вошло в минимальный набор
  unique_keys          сами ключи: сколько запросов агента их вернуло, из каких структур, примеры запросов
  min_set              минимальный набор запросов

Что в ответе status=done (он же файл summary):
  ключи без поля sources (keyword, weight, agents, n_structures, exclusive_structure,
  google_types, google_subtypes), статистика (summary_by_agent / type / family / structure),
  health, analysis, geo, experiments (блоки «человеческая сессия» и «мобильный» целиком), список файлов.

Что пишется в файлы на сервере (<RUNS_DIR>/<run_id>/):
  trace.jsonl.gz              полный трейс, одна запись на строку
  keywords.jsonl.gz           ключи с полем sources (откуда пришёл каждый)
  request_log.jsonl.gz        каждый запрос по времени, включая отложенные 429
  summary_by_suffix.json.gz   статистика по каждому лейблу и агенту
  summary.json.gz             то же, что отдаёт status=done
  meta.json                   сид, параметры, время, статус

RUNS_DIR: переменная окружения SUFFIX_EN_RUNS_DIR; иначе /var/data/suffix_en_runs (постоянные
данные сервера); если /var/data нет — папка suffix_en_runs рядом с проектом.

Пока идёт прогон, заняты все адреса пула прокси: другие парсеры запускать нельзя.
Эндпоинт не даёт запустить второй EN-прогон, но о других парсерах он не знает.
"""

import os
import re
import gzip
import json
import time
import asyncio
import heapq
import traceback
from typing import Optional

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse

# [PREFIX] в суффиксном эндпоинте: from parser.suffix_parser_en import SuffixParserEN, PARSER_BUILD
#                                 from parser.suffix_generator_en import GENERATOR_BUILD
# [INFIX] в префиксном эндпоинте: from parser.prefix_parser_en import PrefixParserEN, PARSER_BUILD
#                                 from parser.prefix_generator_en import GENERATOR_BUILD
# [MISSED] в инфиксном эндпоинте: from parser.infix_parser_en import InfixParserEN, PARSER_BUILD
#                                 from parser.infix_generator_en import GENERATOR_BUILD
from parser.missed_parser_en import MissedParserEN, PARSER_BUILD
from parser.missed_generator_en import GENERATOR_BUILD, MissedGeneratorEN
# [PREFIX] анализ общий: модуль читает только trace.jsonl.gz прогона и пишет analysis.json.gz в ту же папку
from parser import suffix_analysis_en as AN          # v0.5: связки и покрытие по прогону

# ENDPOINT_BUILD = "suffix_endpoint_en_0.1"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.2"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.3"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.4"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.5"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.6"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.7"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.8"     # сборка суффиксного эндпоинта, с которой снята копия
# ENDPOINT_BUILD = "prefix_endpoint_en_0.1"     # сборка префиксного эндпоинта, с которой снята копия
# ENDPOINT_BUILD = "infix_endpoint_en_0.1"      # сборка инфиксного эндпоинта, с которой снята копия
ENDPOINT_BUILD = "missed_endpoint_en_0.1"

# файлы прогона, которые можно скачать: имя в запросе → имя файла
RUN_FILES = {
    "trace": "trace.jsonl.gz",
    "keywords": "keywords.jsonl.gz",
    "request_log": "request_log.jsonl.gz",
    "summary_by_suffix": "summary_by_suffix.json.gz",
    "summary": "summary.json.gz",
}
_RUN_ID_RE = re.compile(r"^\d{8}-\d{6}-[a-z0-9-]{1,40}$")

_parser: Optional[MissedParserEN] = None
_runs: dict = {}            # run_id → состояние прогона (в памяти процесса)
_current: dict = {"run_id": None, "task": None}


def get_missed_parser_en() -> MissedParserEN:
    global _parser
    if _parser is None:
        _parser = MissedParserEN(lang="en")
    return _parser


# def _runs_dir() -> str:
#     d = os.getenv("SUFFIX_EN_RUNS_DIR")
#     if not d:
#         if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
#             d = "/var/data/suffix_en_runs"
#         else:
#             d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "suffix_en_runs")
#     os.makedirs(d, exist_ok=True)
#     return d

# [PREFIX] своя папка прогонов и защита сырья суффикса
def _suffix_runs_dir_path() -> str:
    """Где лежат прогоны EN-суффикса (тот же расчёт, что в suffix_endpoint_en._runs_dir). Только путь:
    папка здесь не создаётся и не читается."""
    d = os.getenv("SUFFIX_EN_RUNS_DIR")
    if not d:
        if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
            d = "/var/data/suffix_en_runs"
        else:
            d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "suffix_en_runs")
    return os.path.realpath(d)


# def _runs_dir() -> str:
#     d = os.getenv("PREFIX_EN_RUNS_DIR")
#     if not d:
#         if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
#             d = "/var/data/prefix_en_runs"
#         else:
#             d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "prefix_en_runs")
#     rp, sp = os.path.realpath(d), _suffix_runs_dir_path()
#     if rp == sp or rp.startswith(sp + os.sep) or sp.startswith(rp + os.sep):
#         raise RuntimeError(
#             f"папка прогонов префикса ({rp}) совпадает с папкой прогонов суффикса ({sp}) или пересекается с ней; "
#             "задайте PREFIX_EN_RUNS_DIR отдельной папкой")
#     os.makedirs(d, exist_ok=True)
#     return d

# [INFIX] своя папка прогонов и защита сырья суффикса и префикса
def _prefix_runs_dir_path() -> str:
    """Где лежат прогоны EN-префикса (тот же расчёт, что в prefix_endpoint_en._runs_dir). Только путь:
    папка здесь не создаётся и не читается."""
    d = os.getenv("PREFIX_EN_RUNS_DIR")
    if not d:
        if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
            d = "/var/data/prefix_en_runs"
        else:
            d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "prefix_en_runs")
    return os.path.realpath(d)


def _infix_runs_dir_path() -> str:
    """[MISSED] Где лежат прогоны EN-инфикса (тот же расчёт, что в infix_endpoint_en._runs_dir). Только путь."""
    d = os.getenv("INFIX_EN_RUNS_DIR")
    if not d:
        if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
            d = "/var/data/infix_en_runs"
        else:
            d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "infix_en_runs")
    return os.path.realpath(d)


def _runs_dir() -> str:
    d = os.getenv("MISSED_EN_RUNS_DIR")
    if not d:
        if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
            d = "/var/data/missed_en_runs"
        else:
            d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "missed_en_runs")
    rp = os.path.realpath(d)
    # for other, op in (("суффикса", _suffix_runs_dir_path()), ("префикса", _prefix_runs_dir_path())):
    for other, op in (("суффикса", _suffix_runs_dir_path()), ("префикса", _prefix_runs_dir_path()),
                      ("инфикса", _infix_runs_dir_path())):                     # [MISSED]
        if rp == op or rp.startswith(op + os.sep) or op.startswith(rp + os.sep):
            raise RuntimeError(
                f"папка прогонов упущенных ключей ({rp}) совпадает с папкой прогонов {other} ({op}) "
                "или пересекается с ней; задайте MISSED_EN_RUNS_DIR отдельной папкой")
    os.makedirs(d, exist_ok=True)
    return d


def _suffix_busy() -> Optional[dict]:
    """[PREFIX] Идёт ли прогон или очередь EN-суффикса: пул адресов один на все парсеры.
    Модуль суффикса только читается. Не подключён или не читается — считаем, что свободно."""
    try:
        from parser import suffix_endpoint_en as _sfx
        if _sfx._run_is_active():
            return {"parser": "suffix-en", "what": "run", "id": _sfx._current.get("run_id")}
        if _sfx._batch.get("task") is not None:
            return {"parser": "suffix-en", "what": "batch", "id": (_sfx._batch.get("state") or {}).get("batch_id")}
    except Exception:
        return None
    return None


def _prefix_busy() -> Optional[dict]:
    """[INFIX] Идёт ли прогон или очередь EN-префикса. Модуль префикса только читается.
    Не подключён или не читается — считаем, что свободно."""
    try:
        from parser import prefix_endpoint_en as _pfx
        if _pfx._run_is_active():
            return {"parser": "prefix-en", "what": "run", "id": _pfx._current.get("run_id")}
        if _pfx._batch.get("task") is not None:
            return {"parser": "prefix-en", "what": "batch", "id": (_pfx._batch.get("state") or {}).get("batch_id")}
    except Exception:
        return None
    return None


def _infix_busy() -> Optional[dict]:
    """[MISSED] Идёт ли прогон или очередь EN-инфикса. Модуль инфикса только читается.
    Не подключён или не читается — считаем, что свободно."""
    try:
        from parser import infix_endpoint_en as _ifx
        if _ifx._run_is_active():
            return {"parser": "infix-en", "what": "run", "id": _ifx._current.get("run_id")}
        if _ifx._batch.get("task") is not None:
            return {"parser": "infix-en", "what": "batch", "id": (_ifx._batch.get("state") or {}).get("batch_id")}
    except Exception:
        return None
    return None


def _pool_busy() -> Optional[dict]:
    """[INFIX] Пул адресов один на три парсера: занят ли он суффиксом или префиксом.
    [MISSED] …или инфиксом."""
    # return _suffix_busy() or _prefix_busy()
    return _suffix_busy() or _prefix_busy() or _infix_busy()


def _missed_variant_count(seed: str) -> int:
    """[MISSED] Сколько у сида сломанных вариантов, которых не было в картах суффикса и префикса."""
    return len(MissedGeneratorEN().broken_variants(seed).variants)


NO_VARIANTS_ERROR = ("у сида нет сломанных вариантов, которых не было в картах суффикса и префикса "
                     "(нет латинских слов от 3 букв, слов с цифрой и границ между словами)")


def _seed_word_count(seed: str) -> int:
    return len((seed or "").split())


ONE_WORD_SEED_ERROR = ("в сиде одно слово — мест вставки нет: инфикс вставляет слова между словами сида, "
                       "нужен сид из двух и более слов")


def _make_run_id(seed: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", seed.lower()).strip("-")[:40].strip("-") or "seed"
    return time.strftime("%Y%m%d-%H%M%S", time.gmtime()) + "-" + slug


def _run_path(run_id: str) -> Optional[str]:
    if not run_id or not _RUN_ID_RE.match(run_id):
        return None
    return os.path.join(_runs_dir(), run_id)


def _write_json_gz(path: str, obj) -> int:
    with gzip.open(path, "wt", encoding="utf-8", compresslevel=5) as f:
        json.dump(obj, f, ensure_ascii=False)
    return os.path.getsize(path)


def _write_jsonl_gz(path: str, rows) -> int:
    with gzip.open(path, "wt", encoding="utf-8", compresslevel=5) as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False))
            f.write("\n")
    return os.path.getsize(path)


# v0.2 — отчёт по агентам
UNIQUE_KEY_EXAMPLES = 5         # сколько примеров запросов хранить у каждого уникального ключа
UNIQUE_KEY_STRUCTS = 12         # сколько структур перечислять у каждого уникального ключа
# AGENT_TAB_ORDER = ("chrome", "firefox", "safari", "opera", "chrome-omni", "gws-wiz")
# AGENT_TAB_ORDER = ("chrome", "firefox", "safari", "opera", "chrome-omni", "gws-wiz", "chrome-phone")   # v0.4
AGENT_TAB_ORDER = ("chrome", "firefox", "safari", "chrome-omni", "gws-wiz", "chrome-phone")   # [PREFIX] без opera


def _trace_ref(t: dict) -> dict:
    return {"type": t.get("suffix_type"), "structure": t.get("structure"), "label": t.get("suffix_label"),
            "query": t.get("query_sent"), "cp": t.get("cp_tag")}


def _agents_report(result) -> list:
    """По каждому агенту: покрытие общего файла ключей, уникальные ключи и чего они стоили в запросах."""
    kw_agents = {k["keyword"]: (k.get("agents") or []) for k in result.all_keywords}
    kw_weight = {k["keyword"]: k for k in result.all_keywords}
    total = len(kw_agents)
    agents = list(result.summary_by_agent.keys())
    keys_n = {a: 0 for a in agents}
    unique = {a: set() for a in agents}
    for kw, ags in kw_agents.items():
        for a in ags:
            if a in keys_n:
                keys_n[a] += 1
        if len(ags) == 1 and ags[0] in unique:
            unique[ags[0]].add(kw)

    structs = {a: {} for a in agents}          # (type, family, structure) → счётчики
    productive = {a: [] for a in agents}       # [(запись трейса, множество уникальных ключей в ней)]
    kw_hits = {a: {} for a in agents}          # ключ → {"n": запросов, "structs": [...], "examples": [...]}
    for t in result.trace:
        a = t.get("agent")
        if a not in structs or str(t.get("status", "")).startswith("blocked"):
            continue
        skey = (t.get("suffix_type"), t.get("family"), t.get("structure"))
        row = structs[a].get(skey)
        if row is None:
            row = structs[a][skey] = {"requests": 0, "productive": 0, "unique": set(), "min_set": 0}
        row["requests"] += 1
        ua = unique[a]
        if not ua:
            continue
        hit = {r for r in (t.get("results") or []) if r in ua}
        if not hit:
            continue
        row["productive"] += 1
        row["unique"].update(hit)
        productive[a].append((t, hit))
        sname = f"{skey[0]}|{skey[2]}"
        for kw in hit:
            h = kw_hits[a].get(kw)
            if h is None:
                h = kw_hits[a][kw] = {"n": 0, "structs": [], "examples": []}
            h["n"] += 1
            if sname not in h["structs"] and len(h["structs"]) < UNIQUE_KEY_STRUCTS:
                h["structs"].append(sname)
            if len(h["examples"]) < UNIQUE_KEY_EXAMPLES:
                h["examples"].append(_trace_ref(t))

    report = []
    for a in agents:
        # жадный минимальный набор запросов, покрывающий все уникальные ключи агента
        remaining = set(unique[a])
        cand = productive[a]
        heap = [(-len(hit), i) for i, (_t, hit) in enumerate(cand)]
        heapq.heapify(heap)
        min_set = []
        while remaining and heap:
            neg, i = heapq.heappop(heap)
            gain = len(cand[i][1] & remaining)
            if gain == 0:
                continue
            if heap and gain < -heap[0][0]:
                heapq.heappush(heap, (-gain, i))         # оценка устарела — вернуть с новой
                continue
            t, hit = cand[i]
            remaining -= hit
            ref = _trace_ref(t)
            ref["new_keys"] = gain
            min_set.append(ref)
            skey = (t.get("suffix_type"), t.get("family"), t.get("structure"))
            structs[a][skey]["min_set"] += 1

        stat = result.summary_by_agent.get(a, {})
        by_structure = [{
            "type": k[0], "family": k[1], "structure": k[2],
            "requests": v["requests"], "productive_requests": v["productive"],
            "unique_keys": len(v["unique"]), "min_set_requests": v["min_set"],
        } for k, v in structs[a].items() if v["unique"]]
        # by_structure.sort(key=lambda x: (-x["unique_keys"], -x["min_set_requests"], x["requests"],
        #                                  str(x["type"]), str(x["structure"])))
        # сначала структуры, без которых уникальные ключи не собрать (вошли в минимальный набор)
        by_structure.sort(key=lambda x: (-x["min_set_requests"], -x["unique_keys"], x["requests"],
                                         str(x["type"]), str(x["structure"])))
        unique_keys = [{
            "keyword": kw,
            "requests_n": kw_hits[a].get(kw, {}).get("n", 0),
            "structs": kw_hits[a].get(kw, {}).get("structs", []),
            "examples": kw_hits[a].get(kw, {}).get("examples", []),
            "google_subtypes": kw_weight[kw].get("google_subtypes", []),
        } for kw in sorted(unique[a])]
        n_req = stat.get("requests", 0)
        report.append({
            "agent": a,
            "requests": n_req,
            "ok": stat.get("ok", 0), "empty": stat.get("empty", 0),
            "rate_limit": stat.get("rate_limit", 0), "failed": stat.get("failed", 0),
            "keys": keys_n[a],
            "coverage_pct": round(keys_n[a] * 100.0 / total, 2) if total else 0.0,
            "unique": len(unique[a]),
            "unique_pct": round(len(unique[a]) * 100.0 / total, 2) if total else 0.0,
            "productive_requests": len(cand),
            "min_requests": len(min_set),
            "structures_total": len(structs[a]),
            "structures_with_unique": len(by_structure),
            "by_structure": by_structure,
            "unique_keys": unique_keys,
            "min_set": min_set,
        })
    # report.sort(key=lambda r: (-r["requests"], r["agent"]))
    # порядок вкладок: как идут этапы прогона, затем остальные клиенты (youtube, gws-wiz-serp) по числу запросов
    order = {a: i for i, a in enumerate(AGENT_TAB_ORDER)}
    report.sort(key=lambda r: (order.get(r["agent"], len(order)), -r["requests"], r["agent"]))
    return report


def _trace_query(path: str, agent: Optional[str], suffix_type: Optional[str], structure: Optional[str],
                 # status: Optional[str], q: Optional[str], kw: Optional[str], offset: int, limit: int) -> dict:
                 status: Optional[str], q: Optional[str], kw: Optional[str], offset: int, limit: int,
                 gap: Optional[int] = None) -> dict:                                  # [INFIX] + gap
    """Выборка из trace.jsonl.gz. Файл читается целиком (нужно общее число совпадений), строки — по одной."""
    ql = q.lower() if q else None
    sl = structure.lower() if structure else None
    agent_mark = f'"agent": {json.dumps(agent, ensure_ascii=False)}' if agent else None
    kw_mark = json.dumps(kw, ensure_ascii=False) if kw else None
    type_mark = f'"suffix_type": {json.dumps(suffix_type, ensure_ascii=False)}' if suffix_type else None
    status_mark = f'"status": "{status}"' if status in ("ok", "empty", "rate_limit") else None
    rows, matched, scanned = [], 0, 0
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            scanned += 1
            if agent_mark and agent_mark not in line:          # дешёвый отсев до разбора JSON
                continue
            if kw_mark and kw_mark not in line:
                continue
            if type_mark and type_mark not in line:
                continue
            if status_mark and status_mark not in line:
                continue
            if ql and ql not in line.lower():
                continue
            t = json.loads(line)
            if agent and t.get("agent") != agent:
                continue
            if suffix_type and t.get("suffix_type") != suffix_type:
                continue
            if sl and sl not in str(t.get("structure", "")).lower():
                continue
            st = str(t.get("status", ""))
            if status:
                if status == "blocked":
                    if not st.startswith("blocked"):
                        continue
                elif status == "failed":
                    if st in ("ok", "empty", "rate_limit") or st.startswith("blocked"):
                        continue
                elif st != status:
                    continue
            if kw and kw not in (t.get("results") or []):
                continue
            if gap is not None and t.get("gap_index") != gap:       # [INFIX] номер места вставки
                continue
            if ql and not (ql in str(t.get("query_sent", "")).lower() or ql in str(t.get("suffix_label", "")).lower()
                           or any(ql in str(r).lower() for r in (t.get("results") or []))):
                continue
            matched += 1
            if matched > offset and len(rows) < limit:
                rows.append(t)
    return {"scanned": scanned, "matched": matched, "offset": offset, "limit": limit, "rows": rows}


# v0.3 — короткая сводка
DIGEST_TOP_STRUCTURES = 60      # строк в таблицах лучших структур
DIGEST_AGENT_STRUCTURES = 25    # структур на агента
DIGEST_SAMPLE_KEYS = 20         # примеров ключей в каждом списке


def _has_seed_words(keyword: str, seed_tokens: list) -> bool:
    toks = set(str(keyword).lower().split())
    return all(t in toks for t in seed_tokens)


def _build_digest(S: dict) -> dict:
    """Короткая сводка из полной (ответа status=done). Только счёт и вырезки — ничего нового не запрашивает."""
    kws = S.get("keywords") or []
    total = len(kws)
    seed_tokens = str(S.get("seed", "")).lower().split()
    rep = S.get("agents_report") or []
    agents = [a["agent"] for a in rep]

    sets = {a: set() for a in agents}
    no_seed_total, no_seed_by_agent, no_seed_unique = 0, {a: 0 for a in agents}, {a: 0 for a in agents}
    no_seed_samples = []
    for k in kws:
        ags = k.get("agents") or []
        for a in ags:
            if a in sets:
                sets[a].add(k["keyword"])
        if not _has_seed_words(k["keyword"], seed_tokens):
            no_seed_total += 1
            for a in ags:
                if a in no_seed_by_agent:
                    no_seed_by_agent[a] += 1
            if len(ags) == 1 and ags[0] in no_seed_unique:
                no_seed_unique[ags[0]] += 1
            if len(no_seed_samples) < DIGEST_SAMPLE_KEYS:
                no_seed_samples.append(k["keyword"])

    # порядок «по одному»: каждый раз агент, добавляющий больше всего ещё не собранных ключей
    req = {a["agent"]: a["requests"] for a in rep}
    got, left, greedy, cum_req = set(), set(agents), [], 0
    while left:
        # при равенстве — меньше запросов, затем порядок вкладок
        best = max(left, key=lambda a: (len(sets[a] - got), -req.get(a, 0), -agents.index(a)))
        adds = len(sets[best] - got)
        got |= sets[best]
        left.discard(best)
        cum_req += req.get(best, 0)
        greedy.append({"agent": best, "adds": adds, "cum_keys": len(got),
                       "cum_pct": round(len(got) * 100.0 / total, 2) if total else 0.0, "cum_requests": cum_req})

    overlap = {a: {b: (round(len(sets[a] & sets[b]) * 100.0 / len(sets[a]), 1) if sets[a] else None)
                   for b in agents if b != a} for a in agents}

    agents_out = []
    for a in rep:
        min_by_type: dict = {}
        for m in a.get("min_set") or []:
            min_by_type[m.get("type")] = min_by_type.get(m.get("type"), 0) + 1
        uniq_by_type: dict = {}
        for srow in a.get("by_structure") or []:
            uniq_by_type[srow["type"]] = uniq_by_type.get(srow["type"], 0) + srow["min_set_requests"]
        agents_out.append({
            "agent": a["agent"], "requests": a["requests"], "ok": a.get("ok"), "empty": a.get("empty"),
            "rate_limit": a.get("rate_limit"), "failed": a.get("failed"),
            "keys": a["keys"], "coverage_pct": a["coverage_pct"],
            "unique": a["unique"], "unique_pct": a["unique_pct"],
            "unique_without_seed_words": no_seed_unique.get(a["agent"], 0),
            "keys_without_seed_words": no_seed_by_agent.get(a["agent"], 0),
            "productive_requests": a["productive_requests"], "min_requests": a["min_requests"],
            "structures_with_unique": a.get("structures_with_unique"), "structures_total": a.get("structures_total"),
            "min_set_by_type": dict(sorted(min_by_type.items(), key=lambda x: -x[1])),
            "top_structures": [{k: srow[k] for k in ("type", "structure", "requests", "productive_requests",
                                                     "unique_keys", "min_set_requests")}
                               for srow in (a.get("by_structure") or [])[:DIGEST_AGENT_STRUCTURES]],
            "sample_unique_keys": [u["keyword"] for u in (a.get("unique_keys") or [])[:DIGEST_SAMPLE_KEYS]],
        })

    sbs = S.get("summary_by_structure") or []
    cols = ("type", "structure", "agent", "requests", "ok", "empty", "keywords", "exclusive",
            "exclusive_any_agent", "new_per_request")
    top_excl = sorted(sbs, key=lambda r: (-r.get("exclusive_any_agent", 0), -r.get("keywords", 0)))[:DIGEST_TOP_STRUCTURES]
    top_npr = sorted((r for r in sbs if r.get("requests", 0) >= 10 and r.get("exclusive_any_agent", 0) > 0),
                     key=lambda r: (-r.get("new_per_request", 0), -r.get("exclusive_any_agent", 0)))[:DIGEST_TOP_STRUCTURES]
    by_type_agent: dict = {}
    for r in S.get("summary_by_family") or []:
        row = by_type_agent.setdefault(f"{r.get('type')}|{r.get('agent')}",
                                       {"requests": 0, "ok": 0, "empty": 0, "exclusive_any_agent_sum": 0})
        row["requests"] += r.get("requests", 0)
        row["ok"] += r.get("ok", 0)
        row["empty"] += r.get("empty", 0)
        row["exclusive_any_agent_sum"] += r.get("exclusive_any_agent", 0)

    def _cut(lst):
        lst = list(lst or [])
        return {"n": len(lst), "sample": lst[:DIGEST_SAMPLE_KEYS]}

    exp = S.get("experiments") or {}
    blocks: dict = {}
    H = exp.get("human")
    if isinstance(H, dict) and "vs_control" in H:
        c = H["vs_control"]
        blocks["human"] = {
            "status": H.get("status"), "stopped": H.get("stopped"), "statuses": H.get("statuses"),
            "control_statuses": H.get("control_statuses"), "noise": len(H.get("noise") or []),
            "noise_skipped": H.get("noise_skipped"), "session_open": H.get("session_open"),
            "identical": c.get("identical"), "same_set": c.get("same_set"), "different": c.get("different"),
            "not_comparable": c.get("not_comparable"),
            "new_vs_control": _cut(c.get("new_keys")), "lost_vs_control": _cut(c.get("lost_keys")),
            "new_vs_map": _cut(H.get("new_vs_map")),
        }
    M = exp.get("mobile")
    if isinstance(M, dict) and M.get("variants"):
        blocks["mobile"] = [{
            "id": v.get("id"), "status": v.get("status"), "stopped": v.get("stopped"), "statuses": v.get("statuses"),
            "keys": len({k for r in (v.get("requests") or []) for k in (r.get("results") or [])}),
            "search_request": v.get("search_request"),
            "new_vs_control": _cut((v.get("vs_control") or {}).get("new_keys")) if v.get("vs_control") else None,
            "new_vs_phone": _cut((v.get("vs_phone") or {}).get("new_keys")) if v.get("vs_phone") else None,
            "new_vs_map": _cut(v.get("new_vs_map")),
        } for v in M["variants"]]

    h = S.get("health") or {}
    return {
        "method": "missed-map-en-digest", "run_id": S.get("run_id"), "seed": S.get("seed"),
        "params": S.get("params"), "builds": S.get("builds"),
        "started_at": S.get("started_at"), "finished_at": S.get("finished_at"), "time_ms": S.get("time_ms"),
        "total_keys": total, "counts": S.get("counts"),
        "keys_without_seed_words": {"n": no_seed_total, "pct": round(no_seed_total * 100.0 / total, 2) if total else 0.0,
                                    "sample": no_seed_samples},
        "health": {k: h.get(k) for k in ("sent", "ok", "empty", "rate_limit", "failed", "rate_limit_share", "by_status",
                                         "bigram", "trends_seen", "run_mode", "sequential",
                                         "simple_sweep_skipped_as_duplicate")},
        "agents": agents_out,
        "greedy_order": greedy,
        "overlap_pct": overlap,
        "summary_by_type": S.get("summary_by_type"),
        "by_type_agent": by_type_agent,
        "top_structures_by_exclusive": [{k: r.get(k) for k in cols} for r in top_excl],
        "top_structures_by_new_per_request": [{k: r.get(k) for k in cols} for r in top_npr],
        "blocks": blocks,
        # [INFIX] проба мест вставки: живые и мёртвые места, вставки по агентам, примеры
        "probe": (S.get("analysis") or {}).get("probe"),
        "by_gap": (S.get("analysis") or {}).get("by_gap"),
    }


def _load_summary(run_dir: str) -> dict:
    with gzip.open(os.path.join(run_dir, RUN_FILES["summary"]), "rt", encoding="utf-8") as f:
        return json.load(f)


def _build_summary(run_id: str, meta: dict, result) -> dict:
    """Ответ status=done: статистика и ключи. Тяжёлое (трейс, sources, request_log) — только в файлах."""
    keywords = [{
        "keyword": k["keyword"],
        "weight": k["weight"],
        "agents": k.get("agents", []),
        "n_structures": k.get("n_structures"),
        "exclusive_structure": k.get("exclusive_structure"),
        "google_types": k.get("google_types", []),
        "google_subtypes": k.get("google_subtypes", []),
    } for k in result.all_keywords]
    return {
        "method": "missed-map-en",
        "status": "done",
        "run_id": run_id,
        "seed": meta["seed"],
        "params": meta["params"],
        "builds": {"endpoint": ENDPOINT_BUILD, "parser": PARSER_BUILD, "generator": GENERATOR_BUILD},
        "started_at": meta["started_at"],
        "finished_at": meta.get("finished_at"),
        "total": len(keywords),
        "time_ms": result.total_time_ms,
        "counts": {
            "total_queries": result.total_queries,
            "successful_queries": result.successful_queries,
            "empty_queries": result.empty_queries,
            "rate_limited_queries": result.rate_limited_queries,
            "error_queries": result.error_queries,
            "blocked_queries": result.blocked_queries,
        },
        "keywords": keywords,
        "analysis": result.analysis,
        "geo": result.geo,
        "health": result.health,
        "summary_by_agent": result.summary_by_agent,
        "summary_by_type": result.summary_by_type,
        "summary_by_family": result.summary_by_family,
        "summary_by_structure": result.summary_by_structure,
        "experiments": result.experiments,
        "agents_report": _agents_report(result),        # v0.2
    }


def _save_run(run_dir: str, summary: Optional[dict], result, run_id: str = "", meta: Optional[dict] = None) -> dict:
    """Запись файлов прогона. Вызывается в отдельном потоке, чтобы сервер отвечал на запросы.
    v0.2: summary=None — сводка (с отчётом по агентам) собирается здесь же, в потоке."""
    if summary is None:
        summary = _build_summary(run_id, meta, result)
    files = {}
    files["trace"] = _write_jsonl_gz(os.path.join(run_dir, RUN_FILES["trace"]), result.trace)
    files["keywords"] = _write_jsonl_gz(os.path.join(run_dir, RUN_FILES["keywords"]), result.all_keywords)
    files["request_log"] = _write_jsonl_gz(os.path.join(run_dir, RUN_FILES["request_log"]), result.request_log)
    files["summary_by_suffix"] = _write_json_gz(os.path.join(run_dir, RUN_FILES["summary_by_suffix"]),
                                                result.summary_by_suffix)
    summary["files"] = {name: {"file": RUN_FILES[name], "bytes": size} for name, size in files.items()}
    # свой размер файл summary знать не может — в списке он без поля bytes (одинаково в ответе и на диске)
    summary["files"]["summary"] = {"file": RUN_FILES["summary"]}
    _write_json_gz(os.path.join(run_dir, RUN_FILES["summary"]), summary)
    return summary


def _write_meta(run_dir: str, meta: dict) -> None:
    tmp = os.path.join(run_dir, "meta.json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=1)
    os.replace(tmp, os.path.join(run_dir, "meta.json"))


def _read_meta(run_dir: str) -> Optional[dict]:
    try:
        with open(os.path.join(run_dir, "meta.json"), encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _latest_run_id() -> Optional[str]:
    if _current["run_id"]:
        return _current["run_id"]
    try:
        ids = sorted(d for d in os.listdir(_runs_dir()) if _RUN_ID_RE.match(d))
    except Exception:
        ids = []
    return ids[-1] if ids else None


async def _execute(run_id: str, run_dir: str, meta: dict, parse_kwargs: dict) -> None:
    state = _runs[run_id]
    try:
        result = await get_missed_parser_en().parse(progress=state["progress"], **parse_kwargs)
        meta["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        state["phase"] = "saving"
        # summary = _build_summary(run_id, meta, result)
        # summary = await asyncio.to_thread(_save_run, run_dir, summary, result)
        summary = await asyncio.to_thread(_save_run, run_dir, None, result, run_id, meta)
        del result
        meta["status"] = "done"
        meta["total_keywords"] = summary["total"]
        meta["total_queries"] = summary["counts"]["total_queries"]
        _write_meta(run_dir, meta)
        state["summary"] = summary
        state["status"] = "done"
    except Exception as e:  # noqa: BLE001
        meta["status"] = "error"
        meta["error"] = f"{type(e).__name__}: {e}"
        meta["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        try:
            _write_meta(run_dir, meta)
            with open(os.path.join(run_dir, "error.txt"), "w", encoding="utf-8") as f:
                f.write(traceback.format_exc())
        except Exception:
            pass
        state["status"] = "error"
        state["error"] = meta["error"]
    finally:
        state["progress"].pop("snapshot", None)       # отпустить ссылки на данные прогона
        state["finished_ts"] = time.time()
        if _current["run_id"] == run_id:
            _current["task"] = None
        # в памяти остаётся только последний завершённый прогон; остальные читаются с диска
        for rid in [r for r, s in _runs.items() if r != run_id and s["status"] != "running"]:
            _runs.pop(rid, None)



# ══════════════════════════════════════════════════════════════════════
# v0.5 — очередь прогонов (ночное задание Andrew, 05.12.2026)
#   Сиды идут по порядку. Перед каждым прогоном проверяется пул; после прогона считаются сбои.
#   Сбоев больше 3 % — задержка увеличивается, сид идёт заново. Прогон без сбоев — сразу анализ
#   связок (suffix_analysis_en). Сид не прошёл на самой большой задержке — очередь останавливается.
# ══════════════════════════════════════════════════════════════════════
# BATCH_PACE_LADDER = [(0.35, 0.40), (0.55, 0.60), (0.80, 0.85)]   # пауза перед запросом, сек
# v0.7 (06.12.2026, решение Andrew): лестница от быстрого темпа к медленному; сбой — ступень медленнее.
# С accel=1 после чистого прогона следующая ступень быстрее, пока какая-то ступень не даст сбой.
BATCH_PACE_LADDER = [(0.10, 0.15), (0.20, 0.25), (0.35, 0.40), (0.55, 0.60), (0.80, 0.85)]
# BATCH_PACE_DEFAULT_LEVEL = 3         # 0,55–0,60: на нём прогоны проходили без блокировки адресов
# [PREFIX] темп, найденный на суффиксе (решение Andrew 06.12.2026, 15:29): 0,35 для выносливых адресов и
# 0,55 для чувствительных, без ускорения; 0,20 не использовать. Очередь суффикса запускалась с
# pace_level=2, accel=0, fastest_level=2, slow_ips=<23 адреса> — здесь это значения по умолчанию.
BATCH_PACE_DEFAULT_LEVEL = 2         # 0,35–0,40 — ступень очереди и одиночного запуска
BATCH_MIN_LEVEL = 2                  # быстрее 0,35 префикс не идёт ни при каких параметрах
BATCH_SLOW_IP_LEVEL = 3              # 0,55–0,60 — ступень чувствительных адресов
# 23 адреса, которые Google на паузе 0,35 блокировал целиком (список повторился дважды один в один)
MISSED_SLOW_IPS = ("ip01", "ip02", "ip03", "ip04", "ip07", "ip08", "ip09", "ip11", "ip13", "ip15", "ip17", "ip22",
                   "ip24", "ip25", "ip27", "ip29", "ip32", "ip33", "ip36", "ip40", "ip44", "ip45", "ip48")
BATCH_ACCEL_MAX_FAIL_PCT = 1.0       # «чистый» прогон для ускорения: сбоев не больше 1 %
# v0.8 (06.12.2026, решение Andrew «ДА» на темп по адресам): адрес, выведенный в прогоне по 403,
# дальше идёт на ступень медленнее той, на которой его вывели; остальные — на ступени очереди.
BATCH_IP_BLOCK_STATUSES = ("http_403",)
BATCH_MAX_FAIL_SHARE = 0.03          # сбоев не более 3 %
BATCH_PROBE_EVERY_SEC = 300          # как часто проверять пул, пока он заблокирован
BATCH_POOL_WAIT_MAX_SEC = 3 * 3600   # дольше не ждём — очередь останавливается
BATCH_POOL_MAX_BLOCKED = 0           # сколько заблокированных адресов допускается перед стартом
# адрес может остаться заблокированным надолго: после часа ожидания прогон идёт без таких адресов,
# если их не больше пяти
# BATCH_POOL_STUCK_AFTER_SEC = 3600
BATCH_POOL_STUCK_AFTER_SEC = 0       # Andrew 01.01.2027, 00:34: «не жди, пропускай этот ай пи»: заблокированные адреса (не больше BATCH_POOL_STUCK_MAX)
                                     # исключаются из прогона сразу, очередь не ждёт, пока Google их откроет
BATCH_POOL_STUCK_MAX = 5
BATCH_MAX_SEEDS = 40

_batch: dict = {"state": None, "task": None, "stop": False}


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _proven_tempo() -> dict:
    """[PREFIX] Параметры темпа для parse(): общая пауза, пауза чувствительных адресов, порог остановки."""
    return {
        "stage_pause": tuple(BATCH_PACE_LADDER[BATCH_PACE_DEFAULT_LEVEL]),
        "ip_pause": {ip: tuple(BATCH_PACE_LADDER[BATCH_SLOW_IP_LEVEL]) for ip in MISSED_SLOW_IPS},
        "abort_fail_share": BATCH_MAX_FAIL_SHARE,
    }


def _batch_path(batch_id: str) -> str:
    return os.path.join(_runs_dir(), f"_batch-{batch_id}.json")


def _batch_save(state: dict) -> None:
    try:
        tmp = _batch_path(state["batch_id"]) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=1)
        os.replace(tmp, _batch_path(state["batch_id"]))
    except Exception:
        pass


def _batch_latest_from_disk() -> Optional[dict]:
    try:
        names = sorted(n for n in os.listdir(_runs_dir()) if n.startswith("_batch-") and n.endswith(".json"))
        if not names:
            return None
        with open(os.path.join(_runs_dir(), names[-1]), encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _run_is_active() -> bool:
    rid = _current["run_id"]
    return bool(rid and _runs.get(rid, {}).get("status") == "running")


async def _launch_run(seed_clean: str, country: str, language: str, city: Optional[str],
                      extra_parse: dict, note: Optional[dict] = None) -> str:
    """Полная карта со всеми блоками и агентами — как запуск со стенда; плюс параметры темпа."""
    params = {
        "country": country, "language": language, "city": city,
        "include_base": True, "include_triggers": True, "include_morph": True,
        # "include_experiments": True, "include_human": True, "include_mobile": True,
        "include_experiments": True, "include_human": False, "include_mobile": False,   # [MISSED] блоков нет
        "include_extra_agents": True, "extra_agents": None,
    }
    # params.update({k: (list(v) if isinstance(v, tuple) else v) for k, v in extra_parse.items()})
    # v0.6: сам набор запросов урезанной карты в meta не пишется — только его размер
    params.update({k: (list(v) if isinstance(v, tuple) else v) for k, v in extra_parse.items()
                   if k != "only_requests"})
    if extra_parse.get("only_requests") is not None:
        params["only_requests_n"] = len(extra_parse["only_requests"])
    if note:
        params["batch"] = note
    run_id = _make_run_id(seed_clean)
    while run_id in _runs or os.path.exists(os.path.join(_runs_dir(), run_id)):
        await asyncio.sleep(1.0)
        run_id = _make_run_id(seed_clean)
    run_dir = os.path.join(_runs_dir(), run_id)
    os.makedirs(run_dir, exist_ok=True)
    meta = {"run_id": run_id, "seed": seed_clean, "params": params, "status": "running",
            "started_at": _now_iso(),
            "builds": {"endpoint": ENDPOINT_BUILD, "parser": PARSER_BUILD, "generator": GENERATOR_BUILD}}
    _write_meta(run_dir, meta)
    # parse_kwargs = dict(seed=seed_clean, country=country, language=language, city=city, **extra_parse)
    parse_kwargs = dict(seed=seed_clean, country=country, language=language, city=city,
                        include_human=False, include_mobile=False, **extra_parse)          # [MISSED]
    _runs[run_id] = {"status": "running", "phase": "parsing", "meta": meta, "progress": {},
                     "started_ts": time.time(), "summary": None, "error": None}
    _current["run_id"] = run_id
    _current["task"] = asyncio.create_task(_execute(run_id, run_dir, meta, parse_kwargs))
    return run_id


async def _batch_wait_pool(state: dict, item: dict) -> bool:
    """Ждёт, пока пул отойдёт после блокировки. False — не дождались или очередь остановили."""
    t0 = time.time()
    probes = item.setdefault("pool_probes", [])
    n_probe = 0
    item["exclude_ips"] = []
    while True:
        if _batch["stop"]:
            return False
        # while _run_is_active():                    # прогон, запущенный вручную, — переждать
        # while _run_is_active() or _suffix_busy():      # [PREFIX] …или прогон / очередь суффикса: пул один
        while _run_is_active() or _pool_busy():        # [INFIX] …или суффикса, или префикса
            await asyncio.sleep(15)
        try:
            pr = await get_missed_parser_en().probe_pool(state["country"], state["language"])
        except Exception as e:  # noqa: BLE001
            pr = {"ips": 0, "blocked": [], "errors": {"probe": f"{type(e).__name__}"}, "ok": 0, "statuses": {}}
        row = {"at": _now_iso(), "ips": pr["ips"], "blocked": len(pr["blocked"]), "errors": len(pr["errors"]),
               "ok": pr["ok"], "statuses": pr["statuses"]}
        probes.append(row)
        del probes[:-40]
        state["last_probe"] = row
        _batch_save(state)
        n_probe += 1
        waited = (n_probe - 1) * BATCH_PROBE_EVERY_SEC          # сколько уже ждали (по числу проверок)
        if pr["ok"] > 0 and len(pr["blocked"]) <= BATCH_POOL_MAX_BLOCKED:
            item["pool_wait_sec"] = item.get("pool_wait_sec", 0) + waited
            return True
        if pr["ok"] > 0 and waited >= BATCH_POOL_STUCK_AFTER_SEC and len(pr["blocked"]) <= BATCH_POOL_STUCK_MAX:
            item["pool_wait_sec"] = item.get("pool_wait_sec", 0) + waited
            item["exclude_ips"] = list(pr["blocked"])
            return True
        if waited >= BATCH_POOL_WAIT_MAX_SEC:
            item["pool_wait_sec"] = item.get("pool_wait_sec", 0) + waited
            return False
        await asyncio.sleep(BATCH_PROBE_EVERY_SEC)


# v0.6: очередь разбита на части — один сид, фаза 1 (полные прогоны и анализ),
#       фаза 2 (общая карта и проверка урезанных карт). Прежняя версия — ниже, закомментирована.
async def _batch_run_item(state: dict, item: dict, extra_parse: dict, check_seed: bool) -> Optional[str]:
    """
    Один прогон очереди: дождаться чистого пула → прогон → сбоев не больше порога → run_id.
    Сбоев больше — задержка увеличивается и прогон повторяется.
    None: сид пропущен (item["status"] == "skipped_empty") либо очередь остановлена
    (тогда state["status"] уже не "running").
    """
    while True:
        item["status"] = "waiting_pool"
        _batch_save(state)
        _wait0 = item.get("pool_wait_sec", 0)
        if not await _batch_wait_pool(state, item):
            item["status"] = "stopped"
            state["status"] = "stopped_by_request" if _batch["stop"] else "stopped_pool_blocked"
            return None
        # v0.7: пул был заблокирован после прогона, который сам уложился в порог сбоев —
        #       его ступень слишком быстрая: помечается неудачной, темп на ступень медленнее
        _lvl_prev = state.get("last_run_level")
        # if item.get("pool_wait_sec", 0) > _wait0 and _lvl_prev is not None and state.get("last_run_ok"):
        # v0.8: если блокировка уже отнесена к конкретным адресам (они переведены на ступень медленнее),
        #       ступень очереди неудачной не считается
        if (item.get("pool_wait_sec", 0) > _wait0 and _lvl_prev is not None and state.get("last_run_ok")
                and not state.get("last_run_new_slow")):
            if _lvl_prev not in state["failed_levels"]:
                state["failed_levels"].append(_lvl_prev)
            state["pace_level"] = min(max(state["pace_level"], _lvl_prev + 1), len(BATCH_PACE_LADDER) - 1)
            state["last_run_ok"] = False
        if check_seed and "seed_probe" not in item:
            try:
                sp = await get_missed_parser_en().probe_seed(item["seed"], state["country"], state["language"])
            except Exception as e:  # noqa: BLE001
                sp = {"suggestions": None, "answered": False, "alive": True, "error": type(e).__name__}
            item["seed_probe"] = {k: sp.get(k) for k in ("suggestions", "answered", "alive", "error")}
            if sp.get("answered") and not sp.get("alive"):
                item["status"] = "skipped_empty"
                _batch_save(state)
                return None
        level = state["pace_level"]
        pace = BATCH_PACE_LADDER[level]
        item["status"] = "running"
        parse_extra = dict(extra_parse)
        parse_extra.update({"stage_pause": tuple(pace), "abort_fail_share": BATCH_MAX_FAIL_SHARE,
                            "exclude_ips": list(item.get("exclude_ips") or [])})
        # v0.8: адреса со своей, более медленной ступенью
        _ip_levels = state.setdefault("ip_levels", {})
        _ip_pause = {ip: tuple(BATCH_PACE_LADDER[min(int(l), len(BATCH_PACE_LADDER) - 1)])
                     for ip, l in _ip_levels.items() if int(l) > level}
        if _ip_pause:
            parse_extra["ip_pause"] = _ip_pause
        run_id = await _launch_run(
            item["seed"], state["country"], state["language"], state.get("city"), parse_extra,
            note={"batch_id": state["batch_id"], "pace": list(pace), "threshold": item.get("threshold")})
        att = {"run_id": run_id, "pace": list(pace), "started_at": _now_iso(),
               "excluded_ips": list(item.get("exclude_ips") or []),
               "pool_wait_sec": item.get("pool_wait_sec", 0),
               "slow_ips": {ip: list(v) for ip, v in sorted(_ip_pause.items())}}      # v0.8
        item["attempts"].append(att)
        _batch_save(state)
        task = _current["task"]
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        st = _runs.get(run_id) or {}
        att["finished_at"] = _now_iso()
        summ = st.get("summary")
        if st.get("status") != "done" or not summ:
            att["result"] = "error"
            att["error"] = st.get("error")
            fail_ok = False
        else:
            c = summ["counts"]
            total = c["total_queries"]
            fails = total - c["successful_queries"] - c["empty_queries"]
            seq = (summ.get("health") or {}).get("sequential") or {}
            att.update(total_queries=total, fails=fails,
                       fail_pct=round(100.0 * fails / max(total, 1), 2),
                       keys=summ["total"], minutes=round(summ["time_ms"] / 60000.0, 1),
                       aborted=seq.get("aborted"), by_status=(summ.get("health") or {}).get("by_status"),
                       dead_ips=len(seq.get("dead_ips") or {}))
            # [INFIX] итог пробы мест вставки
            _pr = (summ.get("analysis") or {}).get("probe") or {}
            att.update(live_gaps=_pr.get("live_gaps"), dead_gaps=_pr.get("dead_gaps"))
            fail_ok = (not seq.get("aborted")) and fails <= BATCH_MAX_FAIL_SHARE * max(total, 1)
            att["result"] = "ok" if fail_ok else "too_many_fails"
            # v0.8: адрес, выведенный по 403, дальше идёт на ступень медленнее той, на которой шёл
            _new_slow = []
            for _ip, _d in sorted((seq.get("dead_ips") or {}).items()):
                if (_d or {}).get("last_status") not in BATCH_IP_BLOCK_STATUSES:
                    continue
                _eff = max(level, int(_ip_levels.get(_ip, level)))
                _nl = min(_eff + 1, len(BATCH_PACE_LADDER) - 1)
                if _nl > int(_ip_levels.get(_ip, -1)):
                    _ip_levels[_ip] = _nl
                    _new_slow.append(_ip)
            att["new_slow_ips"] = _new_slow
        state["last_run_level"] = level                      # v0.7
        state["last_run_ok"] = bool(fail_ok)
        state["last_run_new_slow"] = len(att.get("new_slow_ips") or [])     # v0.8
        _batch_save(state)
        if fail_ok:
            # v0.7: ускорение — после чистого прогона следующая ступень быстрее (только в фазе полных прогонов)
            # решение Andrew 06.12: ускоряться не дальше ступени fastest_level (0,35 → 0,20, и всё)
            if (state.get("accel") and check_seed and level > state.get("fastest_level", 0)
                    and (level - 1) not in state["failed_levels"]
                    and att.get("fail_pct", 100.0) <= BATCH_ACCEL_MAX_FAIL_PCT):
                state["pace_level"] = level - 1
                _batch_save(state)
            return run_id
        if level not in state["failed_levels"]:
            state["failed_levels"].append(level)             # v0.7
        # сбоев больше порога: увеличить задержку и прогнать заново
        if level + 1 >= len(BATCH_PACE_LADDER):
            item["status"] = "failed"
            state["status"] = "stopped_failed_seed"
            return None
        state["pace_level"] = level + 1
        _batch_save(state)


async def _batch_phase2(state: dict) -> None:
    """Шаги 6 и 7: общая карта по всем пройденным сидам и проверка урезанных карт 90 / 80 / 70 %."""
    refs = [{"seed": it["seed"], "run_id": it["run_id"], "run_dir": _run_path(it["run_id"])}
            for it in state["items"] if it["status"] == "done" and it.get("run_id")]
    if not refs:
        return
    state["phase"] = "combine"
    state["current"] = "combine"
    _batch_save(state)
    map_path = _map_path(state["batch_id"])
    C = await asyncio.to_thread(AN.combine_runs, refs, map_path)
    state["map_id"] = state["batch_id"]
    state["combine"] = AN.combine_summary(C)
    state["phase"] = "verify"
    state["verify"] = [{"threshold": T, "seed": r["seed"], "ref_run_id": r["run_id"], "status": "pending",
                        "attempts": []} for T in AN.THRESHOLDS for r in refs]
    _batch_save(state)
    for v in state["verify"]:
        if _batch["stop"]:
            state["status"] = "stopped_by_request"
            return
        state["current"] = f"{v['seed']} @ {v['threshold']}%"
        only = C["maps"]["joint"][str(v["threshold"])]
        run_id = await _batch_run_item(
            state, v, {"only_requests": only, "include_human": False, "include_mobile": False}, False)
        if run_id is None:
            if state["status"] != "running":
                return
            continue
        v["status"] = "comparing"
        _batch_save(state)
        try:
            v["result"] = await asyncio.to_thread(AN.compare_runs, _run_path(v["ref_run_id"]),
                                                  _run_path(run_id), v["threshold"])
            v["run_id"] = run_id
            v["status"] = "done"
        except Exception as e:  # noqa: BLE001
            v["run_id"] = run_id
            v["status"] = "done_compare_error"
            v["error"] = f"{type(e).__name__}: {e}"
        _batch_save(state)


async def _batch_execute(state: dict) -> None:
    try:
        state["phase"] = "runs"
        for item in state["items"]:
            if _batch["stop"]:
                break
            if item["status"] in ("done", "skipped_empty", "done_analysis_error"):
                continue
            state["current"] = item["seed"]
            # run_id = await _batch_run_item(state, item, {}, True)
            _extra1 = {"extra_agents": tuple(state["extra_agents"])} if state.get("extra_agents") else {}   # v0.7
            # [INFIX] флаги пробного сида действуют на все сиды этой очереди
            # [MISSED] флагов пробного сида инфикса нет
            # if state.get("include_trigrams"):
            #     _extra1["include_trigrams"] = True
            # if state.get("include_bigram_conn"):
            #     _extra1["include_bigram_conn"] = True
            run_id = await _batch_run_item(state, item, _extra1, True)
            if run_id is None:
                if state["status"] != "running":
                    return
                continue
            item["status"] = "analysis"
            _batch_save(state)
            try:
                A = await asyncio.to_thread(AN.analyze_run, _run_path(run_id), run_id, item["seed"], True)
                item["analysis"] = AN.summarize(A)
                item["run_id"] = run_id
                item["status"] = "done"
            except Exception as e:  # noqa: BLE001
                item["run_id"] = run_id
                item["status"] = "done_analysis_error"
                item["analysis_error"] = f"{type(e).__name__}: {e}"
            _batch_save(state)
        if _batch["stop"]:
            state["status"] = "stopped_by_request"
            return
        if state.get("auto_verify"):
            await _batch_phase2(state)
        if state["status"] == "running":
            state["status"] = "done"
    except Exception as e:  # noqa: BLE001
        state["status"] = "error"
        state["error"] = f"{type(e).__name__}: {e}"
        state["traceback"] = traceback.format_exc()[-1500:]
    finally:
        state["current"] = None
        state["finished_at"] = _now_iso()
        _batch_save(state)
        _batch["task"] = None


def _map_path(map_id: str) -> str:
    return os.path.join(_runs_dir(), "_maps", f"{map_id}.json.gz")


# ── прежняя версия _batch_execute (v0.5) ──
# async def _batch_execute(state: dict) -> None:
#     try:
#         for item in state["items"]:
#             if _batch["stop"]:
#                 break
#             if item["status"] in ("done", "skipped_empty"):
#                 continue
#             state["current"] = item["seed"]
#             while True:
#                 item["status"] = "waiting_pool"
#                 _batch_save(state)
#                 if not await _batch_wait_pool(state, item):
#                     item["status"] = "stopped"
#                     state["status"] = "stopped_by_request" if _batch["stop"] else "stopped_pool_blocked"
#                     return
#                 # сид вообще даёт подсказки?
#                 if "seed_probe" not in item:
#                     try:
#                         sp = await get_missed_parser_en().probe_seed(item["seed"], state["country"], state["language"])
#                     except Exception as e:  # noqa: BLE001
#                         sp = {"suggestions": None, "answered": False, "alive": True, "error": type(e).__name__}
#                     item["seed_probe"] = {k: sp.get(k) for k in ("suggestions", "answered", "alive", "error")}
#                     if sp.get("answered") and not sp.get("alive"):
#                         item["status"] = "skipped_empty"
#                         _batch_save(state)
#                         break
#                 level = state["pace_level"]
#                 pace = BATCH_PACE_LADDER[level]
#                 item["status"] = "running"
#                 run_id = await _launch_run(
#                     item["seed"], state["country"], state["language"], state.get("city"),
#                     {"stage_pause": tuple(pace), "abort_fail_share": BATCH_MAX_FAIL_SHARE,
#                      "exclude_ips": list(item.get("exclude_ips") or [])},
#                     note={"batch_id": state["batch_id"], "pace": list(pace)})
#                 att = {"run_id": run_id, "pace": list(pace), "started_at": _now_iso(),
#                        "excluded_ips": list(item.get("exclude_ips") or []),
#                        "pool_wait_sec": item.get("pool_wait_sec", 0)}
#                 item["attempts"].append(att)
#                 _batch_save(state)
#                 task = _current["task"]
#                 if task is not None:
#                     await asyncio.gather(task, return_exceptions=True)
#                 st = _runs.get(run_id) or {}
#                 att["finished_at"] = _now_iso()
#                 summ = st.get("summary")
#                 if st.get("status") != "done" or not summ:
#                     att["result"] = "error"
#                     att["error"] = st.get("error")
#                     fail_ok = False
#                 else:
#                     c = summ["counts"]
#                     total = c["total_queries"]
#                     fails = total - c["successful_queries"] - c["empty_queries"]
#                     seq = (summ.get("health") or {}).get("sequential") or {}
#                     att.update(total_queries=total, fails=fails,
#                                fail_pct=round(100.0 * fails / max(total, 1), 2),
#                                keys=summ["total"], minutes=round(summ["time_ms"] / 60000.0, 1),
#                                aborted=seq.get("aborted"), by_status=(summ.get("health") or {}).get("by_status"),
#                                dead_ips=len(seq.get("dead_ips") or {}))
#                     fail_ok = (not seq.get("aborted")) and fails <= BATCH_MAX_FAIL_SHARE * max(total, 1)
#                     att["result"] = "ok" if fail_ok else "too_many_fails"
#                 _batch_save(state)
#                 if fail_ok:
#                     item["status"] = "analysis"
#                     _batch_save(state)
#                     try:
#                         A = await asyncio.to_thread(AN.analyze_run, _run_path(run_id), run_id, item["seed"], True)
#                         item["analysis"] = AN.summarize(A)
#                         item["run_id"] = run_id
#                         item["status"] = "done"
#                     except Exception as e:  # noqa: BLE001
#                         item["run_id"] = run_id
#                         item["status"] = "done_analysis_error"
#                         item["analysis_error"] = f"{type(e).__name__}: {e}"
#                     _batch_save(state)
#                     break
#                 # сбоев больше порога: увеличить задержку и прогнать сид заново
#                 if level + 1 >= len(BATCH_PACE_LADDER):
#                     item["status"] = "failed"
#                     state["status"] = "stopped_failed_seed"
#                     return
#                 state["pace_level"] = level + 1
#                 _batch_save(state)
#         state["status"] = "stopped_by_request" if _batch["stop"] else "done"
#     except Exception as e:  # noqa: BLE001
#         state["status"] = "error"
#         state["error"] = f"{type(e).__name__}: {e}"
#         state["traceback"] = traceback.format_exc()[-1500:]
#     finally:
#         state["current"] = None
#         state["finished_at"] = _now_iso()
#         _batch_save(state)
#         _batch["task"] = None
#
#


def _batch_view(state: dict, full: bool) -> dict:
    out = {k: state.get(k) for k in ("method", "batch_id", "status", "started_at", "finished_at", "current",
                                     "pace_level", "last_probe", "error", "builds",
                                     "phase", "auto_verify", "map_id", "prior",
                                     "accel", "failed_levels", "extra_agents", "fastest_level",
                                     # "ip_levels", "last_run_level", "last_run_ok", "last_run_new_slow")}
                                     "ip_levels", "last_run_level", "last_run_ok", "last_run_new_slow",
                                     "include_trigrams", "include_bigram_conn")}       # [INFIX]
    out["pace"] = BATCH_PACE_LADDER[min(state.get("pace_level", 0), len(BATCH_PACE_LADDER) - 1)]
    items = []
    for it in state["items"]:
        row = {"seed": it["seed"], "status": it["status"], "run_id": it.get("run_id"),
               "attempts": it.get("attempts"), "seed_probe": it.get("seed_probe"),
               "pool_wait_sec": it.get("pool_wait_sec")}
        if full:
            row["analysis"] = it.get("analysis")
            row["analysis_error"] = it.get("analysis_error")
        else:
            a = it.get("analysis")
            if a:
                row["keys"] = a["step2"]["keys_deduplicated"]
                row["map"] = {T: a["step5"][T]["requests"] for T in ("100", "90", "80", "70")}
        items.append(row)
    out["items"] = items
    out["done"] = sum(1 for it in state["items"] if it["status"] == "done")
    out["total"] = len(state["items"])
    # v0.6: общая карта и проверка урезанных карт
    if state.get("combine"):
        if full:
            out["combine"] = state["combine"]
        else:
            out["combine"] = {T: {"union": v["union"]["requests"], "joint": v["joint"]["requests"],
                                  "joint_min_coverage_pct": v["joint"]["min_coverage_pct"]}
                              for T, v in state["combine"]["thresholds"].items()}
    if state.get("verify"):
        out["verify"] = [{"threshold": v["threshold"], "seed": v["seed"], "status": v["status"],
                          "run_id": v.get("run_id"),
                          "requests": (v.get("result") or {}).get("requests"),
                          "coverage_of_full_pct": (v.get("result") or {}).get("coverage_of_full_pct"),
                          "reached": (v.get("result") or {}).get("reached"),
                          "keys_new_vs_full": (v.get("result") or {}).get("keys_new_vs_full"),
                          "attempts": ([{k: a.get(k) for k in ("pace", "result", "fail_pct", "minutes")}
                                        for a in v.get("attempts") or []] if full else len(v.get("attempts") or []))}
                         for v in state["verify"]]
        out["verify_done"] = sum(1 for v in state["verify"] if v["status"] == "done")
    return out


def register_missed_en_endpoint(app: FastAPI):
    """Register /api/missed-map-en (+ /status, /file) on the FastAPI app"""

    @app.get("/api/missed-map-en")
    async def missed_map_en_start(
        seed: str = Query(..., description="Сид на английском"),
        country: str = Query("ie", description="Код страны (gl)"),
        language: str = Query("en", description="Язык (hl)"),
        city: str = Query(None, description="Город для uule; None = Dublin"),
        include_base: bool = Query(True, description="Базовая карта (A, B, C, D, E, SD, SDL, TRG)"),
        include_triggers: bool = Query(True, description="Блок TRG"),
        include_morph: bool = Query(True, description="Блок MORPH"),
        include_experiments: bool = Query(True, description="X_PQ, X_ZP, X_YEAR, X_JOIN и биграммы"),
        # include_human: bool = Query(True, description="Блок «человеческая сессия»"),
        # include_mobile: bool = Query(True, description="Блок «мобильный»"),
        include_human: bool = Query(False, description="[MISSED] у карты нет блока «человеческая сессия»"),
        include_mobile: bool = Query(False, description="[MISSED] у карты нет мобильного блока"),
        include_extra_agents: bool = Query(True, description="Агенты safari, opera, chrome-omni, gws-wiz, chrome-phone на всей карте"),
        extra_agents: str = Query(None, description="Свой список доп. агентов через запятую вместо стандартного"),
        # include_trigrams: bool = Query(False, description="[INFIX] блок ITG: все триграммы в каждом живом месте (пробный сид)"),
        # include_bigram_conn: bool = Query(False, description="[INFIX] блок IBGC: биграмма + связка (пробный сид)"),
    ):
        """Запускает прогон в фоне и сразу отвечает. Состояние — /api/missed-map-en/status."""
        seed_clean = (seed or "").strip()
        if not seed_clean:
            return JSONResponse({"method": "missed-map-en", "status": "error", "error": "empty seed"}, status_code=400)
        # [INFIX] сид из одного слова: мест вставки нет
        # if _seed_word_count(seed_clean) < 2:
        #     return JSONResponse({"method": "missed-map-en", "status": "error", "seed": seed_clean,
        #                          "error": ONE_WORD_SEED_ERROR}, status_code=400)
        # [MISSED] сид без сломанных вариантов
        if _missed_variant_count(seed_clean) == 0:
            return JSONResponse({"method": "missed-map-en", "status": "error", "seed": seed_clean,
                                 "error": NO_VARIANTS_ERROR}, status_code=400)

        running = _current["run_id"]
        if running and _runs.get(running, {}).get("status") == "running":
            st = _runs[running]
            return {"method": "missed-map-en", "status": "busy", "run_id": running, "seed": st["meta"]["seed"],
                    "elapsed_s": round(time.time() - st["started_ts"], 1),
                    "note": "уже идёт прогон; новый не запущен"}

        # [PREFIX] пул один: идёт прогон или очередь суффикса — префикс не запускается
        # _sb = _suffix_busy()
        # if _sb:
        #     return {"method": "prefix-map-en", "status": "busy", "run_id": None, "seed": seed_clean, "busy_by": _sb,
        #             "note": "идёт прогон или очередь EN-суффикса; пул адресов один, префикс не запущен"}
        # [INFIX] …суффикса или префикса — инфикс не запускается
        _sb = _pool_busy()
        if _sb:
            return {"method": "missed-map-en", "status": "busy", "run_id": None, "seed": seed_clean, "busy_by": _sb,
                    "note": "идёт прогон или очередь EN-суффикса, EN-префикса или EN-инфикса; пул адресов один, "
                            "прогон не запущен"}

        agents = None
        if extra_agents is not None:
            agents = tuple(a.strip() for a in extra_agents.split(",") if a.strip())

        params = {
            "country": country, "language": language, "city": city,
            "include_base": include_base, "include_triggers": include_triggers, "include_morph": include_morph,
            "include_experiments": include_experiments, "include_human": include_human,
            "include_mobile": include_mobile, "include_extra_agents": include_extra_agents,
            "extra_agents": list(agents) if agents is not None else None,
            # "include_trigrams": include_trigrams, "include_bigram_conn": include_bigram_conn,     # [INFIX]
        }
        # [PREFIX] одиночный запуск идёт тем же темпом, что очередь (в суффиксе шёл без этих параметров)
        _tempo = _proven_tempo()
        params.update({"stage_pause": list(_tempo["stage_pause"]), "abort_fail_share": _tempo["abort_fail_share"],
                       "ip_pause": {ip: list(v) for ip, v in sorted(_tempo["ip_pause"].items())}})
        run_id = _make_run_id(seed_clean)
        while run_id in _runs or os.path.exists(os.path.join(_runs_dir(), run_id)):
            await asyncio.sleep(1.0)                       # тот же сид в ту же секунду
            run_id = _make_run_id(seed_clean)
        run_dir = os.path.join(_runs_dir(), run_id)
        os.makedirs(run_dir, exist_ok=True)

        meta = {"run_id": run_id, "seed": seed_clean, "params": params, "status": "running",
                "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "builds": {"endpoint": ENDPOINT_BUILD, "parser": PARSER_BUILD, "generator": GENERATOR_BUILD}}
        _write_meta(run_dir, meta)

        parse_kwargs = dict(
            seed=seed_clean, country=country, language=language, city=city,
            include_base=include_base, include_triggers=include_triggers, include_morph=include_morph,
            include_experiments=include_experiments, include_human=include_human,
            include_mobile=include_mobile, include_extra_agents=include_extra_agents,
            extra_agents=agents,
            # include_trigrams=include_trigrams, include_bigram_conn=include_bigram_conn,     # [INFIX]
            **_tempo,                                      # [PREFIX]
        )
        _runs[run_id] = {"status": "running", "phase": "parsing", "meta": meta, "progress": {},
                         "started_ts": time.time(), "summary": None, "error": None}
        _current["run_id"] = run_id
        _current["task"] = asyncio.create_task(_execute(run_id, run_dir, meta, parse_kwargs))
        return {"method": "missed-map-en", "status": "running", "run_id": run_id, "seed": seed_clean,
                "params": params, "builds": meta["builds"]}

    @app.get("/api/missed-map-en/status")
    async def missed_map_en_status(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
        full: int = Query(1, description="1 = у завершённого прогона отдать результат целиком, 0 = только состояние"),
    ):
        rid = run_id or _latest_run_id()
        if not rid:
            return JSONResponse({"method": "missed-map-en", "status": "not_found", "note": "прогонов ещё не было"},
                                status_code=404)
        run_dir = _run_path(rid)
        if run_dir is None:
            return JSONResponse({"method": "missed-map-en", "status": "error", "error": "bad run_id"}, status_code=400)

        st = _runs.get(rid)
        if st is not None:
            if st["status"] == "running":
                snap = None
                fn = st["progress"].get("snapshot")
                if fn:
                    try:
                        snap = fn()
                    except Exception:
                        snap = None
                return {"method": "missed-map-en", "status": "running", "phase": st["phase"], "run_id": rid,
                        "seed": st["meta"]["seed"], "elapsed_s": round(time.time() - st["started_ts"], 1),
                        "progress": snap}
            if st["status"] == "error":
                return {"method": "missed-map-en", "status": "error", "run_id": rid, "seed": st["meta"]["seed"],
                        "error": st["error"]}
            if st["summary"] is not None:
                if full:
                    return st["summary"]
                return {"method": "missed-map-en", "status": "done", "run_id": rid, "seed": st["meta"]["seed"],
                        "total": st["summary"]["total"], "counts": st["summary"]["counts"],
                        "files": st["summary"].get("files")}

        # прогона нет в памяти (сервер перезапускался) — читаем с диска
        meta = _read_meta(run_dir)
        if meta is None:
            return JSONResponse({"method": "missed-map-en", "status": "not_found", "run_id": rid}, status_code=404)
        if meta.get("status") == "running":
            return {"method": "missed-map-en", "status": "interrupted", "run_id": rid, "seed": meta.get("seed"),
                    "note": "сервер был перезапущен во время прогона; результат не сохранён"}
        if meta.get("status") == "error":
            return {"method": "missed-map-en", "status": "error", "run_id": rid, "seed": meta.get("seed"),
                    "error": meta.get("error")}
        if not full:
            return {"method": "missed-map-en", "status": "done", "run_id": rid, "seed": meta.get("seed"),
                    "total": meta.get("total_keywords"), "total_queries": meta.get("total_queries")}
        path = os.path.join(run_dir, RUN_FILES["summary"])
        try:
            def _load():
                with gzip.open(path, "rt", encoding="utf-8") as f:
                    return json.load(f)
            return await asyncio.to_thread(_load)
        except Exception as e:  # noqa: BLE001
            return JSONResponse({"method": "missed-map-en", "status": "error", "run_id": rid,
                                 "error": f"summary не прочитан: {type(e).__name__}"}, status_code=500)

    @app.get("/missed-en")
    async def missed_map_en_page():
        """Стенд missed_en.html с самого сервера (вход — cookie владельца, как у остальных страниц)."""
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static", "missed_en.html")
        if not os.path.isfile(path):
            return JSONResponse({"method": "missed-map-en", "status": "not_found", "note": "static/missed_en.html"},
                                status_code=404)
        return FileResponse(path, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})

    @app.get("/api/missed-map-en/digest")
    async def missed_map_en_digest(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
    ):
        """Короткая сводка завершённого прогона."""
        rid = run_id or _latest_run_id()
        run_dir = _run_path(rid) if rid else None
        if run_dir is None:
            return JSONResponse({"method": "missed-map-en", "status": "error", "error": "bad run_id"}, status_code=400)
        st = _runs.get(rid)
        if st is not None and st["status"] == "running":
            return {"method": "missed-map-en-digest", "status": "running", "run_id": rid}
        try:
            if st is not None and st.get("summary") is not None:
                summary = st["summary"]
            else:
                summary = await asyncio.to_thread(_load_summary, run_dir)
            return await asyncio.to_thread(_build_digest, summary)
        except FileNotFoundError:
            return JSONResponse({"method": "missed-map-en", "status": "not_found", "run_id": rid}, status_code=404)
        except Exception as e:  # noqa: BLE001
            return JSONResponse({"method": "missed-map-en", "status": "error", "run_id": rid,
                                 "error": f"{type(e).__name__}: {e}"}, status_code=500)

    @app.get("/api/missed-map-en/trace")
    async def missed_map_en_trace(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
        agent: str = Query(None, description="chrome | firefox | safari | opera | chrome-omni | gws-wiz | youtube | gws-wiz-serp"),
        suffix_type: str = Query(None, description="A, B, C, D, E, SD, SDL, TRG, M_E, X_PQ …"),
        structure: str = Query(None, description="Часть названия структуры"),
        status: str = Query(None, description="ok | empty | rate_limit | failed | blocked"),
        q: str = Query(None, description="Текст в запросе, лейбле или подсказках"),
        kw: str = Query(None, description="Точный ключ в ответе"),
        gap: int = Query(None, ge=0, description="[INFIX] номер места вставки (0 — блок поломок вне мест)"),
        offset: int = Query(0, ge=0),
        limit: int = Query(200, ge=1, le=1000),
    ):
        """Выборка записей трейса с сервера."""
        rid = run_id or _latest_run_id()
        run_dir = _run_path(rid) if rid else None
        if run_dir is None:
            return JSONResponse({"method": "missed-map-en", "status": "error", "error": "bad run_id"}, status_code=400)
        path = os.path.join(run_dir, RUN_FILES["trace"])
        if not os.path.isfile(path):
            return JSONResponse({"method": "missed-map-en", "status": "not_found", "run_id": rid}, status_code=404)
        t0 = time.time()
        # out = await asyncio.to_thread(_trace_query, path, agent or None, suffix_type or None, structure or None,
        #                               status or None, q or None, kw or None, offset, limit)
        out = await asyncio.to_thread(_trace_query, path, agent or None, suffix_type or None, structure or None,
                                      status or None, q or None, kw or None, offset, limit, gap)     # [INFIX]
        out.update({"method": "missed-map-en-trace", "run_id": rid, "time_ms": round((time.time() - t0) * 1000)})
        return out

    @app.get("/api/missed-map-en/file")
    async def missed_map_en_file(
        run_id: str = Query(..., description="Идентификатор прогона"),
        name: str = Query("trace", description="trace | keywords | request_log | summary_by_suffix | summary"),
    ):
        run_dir = _run_path(run_id)
        fname = RUN_FILES.get(name)
        if run_dir is None or fname is None:
            return JSONResponse({"method": "missed-map-en", "status": "error", "error": "bad run_id or name"},
                                status_code=400)
        path = os.path.join(run_dir, fname)
        if not os.path.isfile(path):
            return JSONResponse({"method": "missed-map-en", "status": "not_found", "run_id": run_id, "name": name},
                                status_code=404)
        return FileResponse(path, media_type="application/gzip", filename=f"{run_id}.{fname}")


    # ── v0.5: очередь прогонов, анализ связок, проверка пула ──────────────

    @app.get("/api/missed-map-en/batch")
    async def missed_map_en_batch(
        seeds: str = Query(..., description="Сиды через вертикальную черту: a|b|c"),
        country: str = Query("ie"), language: str = Query("en"), city: str = Query(None),
        # pace_level: int = Query(0, description="С какой ступени задержки начинать: 0, 1, 2"),
        pace_level: int = Query(-1, description="Ступень темпа: 0 = 0,10 · 1 = 0,20 · 2 = 0,35 · 3 = 0,55 · 4 = 0,80; -1 = как в прежней очереди или 3"),
        accel: int = Query(0, description="1 = после чистого прогона следующий сид идёт на ступень быстрее"),
        # fastest_level: int = Query(1, description="Самая быстрая ступень, до которой разрешено ускоряться (1 = 0,20)"),
        fastest_level: int = Query(2, description="[PREFIX] не используется: ускорение отключено"),
        extra_agents: str = Query(None, description="Дополнительные агенты полных прогонов через запятую; не указано — все"),
        auto_verify: int = Query(0, description="1 = после всех сидов собрать общую карту и прогнать её варианты 90 / 80 / 70 %"),
        prior: str = Query(None, description="batch_id прежней очереди: её пройденные сиды берутся готовыми"),
        slow_ips: str = Query(None, description="Метки адресов через запятую (ip01,ip02): идут на ступени 0,55, если очередь быстрее"),
        # include_trigrams: int = Query(0, description="[INFIX] 1 = блок ITG (триграммы) у всех сидов этой очереди"),
        # include_bigram_conn: int = Query(0, description="[INFIX] 1 = блок IBGC (биграмма + связка) у всех сидов этой очереди"),
    ):
        """Запускает очередь прогонов в фоне. Состояние — /api/missed-map-en/batch/status."""
        if _batch["task"] is not None:
            return {"method": "missed-map-en-batch", "status": "busy", "batch_id": _batch["state"]["batch_id"],
                    "note": "очередь уже идёт; новая не запущена"}
        # [PREFIX] пул один: идёт прогон или очередь суффикса — очередь префикса не запускается
        # _sb = _suffix_busy()
        # if _sb:
        #     return {"method": "prefix-map-en-batch", "status": "busy", "batch_id": None, "busy_by": _sb,
        #             "note": "идёт прогон или очередь EN-суффикса; пул адресов один, очередь префикса не запущена"}
        # [INFIX] …суффикса или префикса — очередь инфикса не запускается
        _sb = _pool_busy()
        if _sb:
            return {"method": "missed-map-en-batch", "status": "busy", "batch_id": None, "busy_by": _sb,
                    "note": "идёт прогон или очередь EN-суффикса, EN-префикса или EN-инфикса; пул адресов один, "
                            "очередь не запущена"}
        lst = []
        for x in (seeds or "").split("|"):
            x = " ".join(x.split())
            if x and x.lower() not in [y.lower() for y in lst]:
                lst.append(x)
        if not lst or len(lst) > BATCH_MAX_SEEDS:
            return JSONResponse({"method": "missed-map-en-batch", "status": "error",
                                 "error": f"нужно от 1 до {BATCH_MAX_SEEDS} сидов"}, status_code=400)
        # [INFIX] сиды из одного слова не принимаются: мест вставки нет
        # _one = [x for x in lst if _seed_word_count(x) < 2]
        # if _one:
        #     return JSONResponse({"method": "missed-map-en-batch", "status": "error", "seeds": _one,
        #                          "error": ONE_WORD_SEED_ERROR}, status_code=400)
        # [MISSED] сиды без сломанных вариантов не принимаются
        _none = [x for x in lst if _missed_variant_count(x) == 0]
        if _none:
            return JSONResponse({"method": "missed-map-en-batch", "status": "error", "seeds": _none,
                                 "error": NO_VARIANTS_ERROR}, status_code=400)
        # level = max(0, min(int(pace_level), len(BATCH_PACE_LADDER) - 1))
        # level = BATCH_PACE_DEFAULT_LEVEL if pace_level < 0 else max(0, min(int(pace_level), len(BATCH_PACE_LADDER) - 1))
        # [PREFIX] быстрее 0,35 не идём
        level = BATCH_PACE_DEFAULT_LEVEL if pace_level < 0 else max(BATCH_MIN_LEVEL, min(int(pace_level), len(BATCH_PACE_LADDER) - 1))
        # [PREFIX] чувствительные адреса: не указано — 23 адреса суффикса; slow_ips=none — без них
        if slow_ips is None:
            _slow = list(MISSED_SLOW_IPS)
        else:
            _slow = [x.strip() for x in slow_ips.split(",") if re.fullmatch(r"ip\d{2,3}", x.strip())]
        _agents = [a.strip() for a in (extra_agents or "").split(",") if a.strip()] or None
        state = {
            "method": "missed-map-en-batch", "batch_id": time.strftime("%Y%m%d-%H%M%S", time.gmtime()),
            "status": "running", "started_at": _now_iso(), "finished_at": None, "current": None,
            "country": country, "language": language, "city": city, "pace_level": level, "last_probe": None,
            "builds": {"endpoint": ENDPOINT_BUILD, "parser": PARSER_BUILD, "generator": GENERATOR_BUILD,
                       "analysis": AN.ANALYSIS_BUILD},
            "rules": {"max_fail_share": BATCH_MAX_FAIL_SHARE, "pace_ladder": BATCH_PACE_LADDER,
                      "pool_max_blocked": BATCH_POOL_MAX_BLOCKED, "probe_every_sec": BATCH_PROBE_EVERY_SEC,
                      "pool_wait_max_sec": BATCH_POOL_WAIT_MAX_SEC},
            "items": [{"seed": x, "status": "pending", "attempts": []} for x in lst],
            # "auto_verify": bool(auto_verify), "prior": prior, "phase": "runs",
            # "accel": bool(accel), "failed_levels": [], "extra_agents": _agents,
            # "fastest_level": max(0, min(int(fastest_level), len(BATCH_PACE_LADDER) - 1)),
            # [PREFIX] карты не строятся, ускорения нет, быстрее 0,35 не идём
            "auto_verify": False, "prior": prior, "phase": "runs",
            "accel": False, "failed_levels": [], "extra_agents": _agents,
            "fastest_level": max(BATCH_MIN_LEVEL, min(int(fastest_level), len(BATCH_PACE_LADDER) - 1)),
            "ignored_params": {k: v for k, v in (("auto_verify", auto_verify), ("accel", accel)) if v},
            "last_run_level": None, "last_run_ok": False,
            # v0.8: ступень по адресам
            # "ip_levels": {x.strip(): BATCH_PACE_DEFAULT_LEVEL for x in (slow_ips or "").split(",")
            #               if re.fullmatch(r"ip\d{2,3}", x.strip())},
            "ip_levels": {x: BATCH_SLOW_IP_LEVEL for x in _slow},          # [PREFIX]
            "last_run_new_slow": 0,
            # [INFIX] флаги пробного сида
            # "include_trigrams": bool(include_trigrams), "include_bigram_conn": bool(include_bigram_conn),
        }
        # v0.6: сиды, уже пройденные в прежней очереди, повторно не гоняются
        if prior:
            try:
                with open(_batch_path(re.sub(r"[^0-9-]", "", prior)), encoding="utf-8") as f:
                    old = json.load(f)
                done_old = {it["seed"].lower(): it for it in old.get("items", [])
                            if it.get("status") == "done" and it.get("run_id")
                            and os.path.isdir(_run_path(it["run_id"]) or "")}
                for i, it in enumerate(state["items"]):
                    if it["seed"].lower() in done_old:
                        state["items"][i] = dict(done_old[it["seed"].lower()])
                        state["items"][i]["from_batch"] = old.get("batch_id")
                # if pace_level == 0:
                #     state["pace_level"] = max(0, min(int(old.get("pace_level", 0)), len(BATCH_PACE_LADDER) - 1))
                # v0.7: ступень прежней очереди ищется по самой паузе (номера ступеней менялись)
                if pace_level < 0:
                    _old_pace = None
                    for it in reversed(old.get("items", [])):
                        for a in reversed(it.get("attempts") or []):
                            if a.get("result") == "ok":
                                _old_pace = tuple(a.get("pace") or ())
                                break
                        if _old_pace:
                            break
                    if _old_pace in BATCH_PACE_LADDER:
                        # state["pace_level"] = BATCH_PACE_LADDER.index(_old_pace)
                        state["pace_level"] = max(BATCH_MIN_LEVEL, BATCH_PACE_LADDER.index(_old_pace))   # [PREFIX]
                # v0.8: ступени адресов прежней очереди сохраняются (берётся более медленная)
                for _ip, _l in (old.get("ip_levels") or {}).items():
                    state["ip_levels"][_ip] = max(int(_l), int(state["ip_levels"].get(_ip, 0)))
            except Exception as e:  # noqa: BLE001
                return JSONResponse({"method": "missed-map-en-batch", "status": "error",
                                     "error": f"прежняя очередь не прочитана: {type(e).__name__}"}, status_code=400)
        _batch["state"] = state
        _batch["stop"] = False
        _batch_save(state)
        _batch["task"] = asyncio.create_task(_batch_execute(state))
        return {"method": "missed-map-en-batch", "status": "running", "batch_id": state["batch_id"],
                "seeds": lst, "pace": BATCH_PACE_LADDER[state["pace_level"]], "rules": state["rules"],
                "auto_verify": state["auto_verify"], "accel": state["accel"], "extra_agents": state["extra_agents"],
                "ip_levels": state["ip_levels"],
                # "include_trigrams": state["include_trigrams"], "include_bigram_conn": state["include_bigram_conn"],
                "carried_done": [it["seed"] for it in state["items"] if it["status"] == "done"]}

    @app.get("/api/missed-map-en/batch/status")
    async def missed_map_en_batch_status(full: int = Query(0, description="1 = со сводками анализа по каждому сиду")):
        state = _batch["state"]
        if state is None:
            state = await asyncio.to_thread(_batch_latest_from_disk)
            if state is None:
                return JSONResponse({"method": "missed-map-en-batch", "status": "not_found"}, status_code=404)
            if state.get("status") == "running":
                state = dict(state)
                state["status"] = "interrupted"          # сервер перезапускался: очередь не идёт
        view = _batch_view(state, bool(full))
        rid = _current["run_id"]
        if _run_is_active():
            fn = _runs[rid]["progress"].get("snapshot")
            try:
                snap = fn() if fn else None
            except Exception:
                snap = None
            view["run"] = {"run_id": rid, "seed": _runs[rid]["meta"]["seed"],
                           "elapsed_s": round(time.time() - _runs[rid]["started_ts"], 1), "progress": snap}
        return view

    @app.get("/api/missed-map-en/batch/stop")
    async def missed_map_en_batch_stop():
        """Останавливает очередь после текущего прогона (идущий прогон не обрывается)."""
        if _batch["task"] is None:
            return {"method": "missed-map-en-batch", "status": "not_running"}
        _batch["stop"] = True
        return {"method": "missed-map-en-batch", "status": "stopping", "batch_id": _batch["state"]["batch_id"]}

    @app.get("/api/missed-map-en/analysis")
    async def missed_map_en_analysis(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
        part: str = Query("summary", description="summary | step3 | maps | full"),
        agent: str = Query(None, description="для part=step3: один агент"),
        threshold: str = Query(None, description="для part=maps: 90 | 80 | 70"),
        force: int = Query(0, description="1 = пересчитать, даже если файл анализа уже есть"),
    ):
        rid = run_id or _latest_run_id()
        run_dir = _run_path(rid) if rid else None
        if run_dir is None or not os.path.isfile(os.path.join(run_dir, RUN_FILES["trace"])):
            return JSONResponse({"method": "missed-map-en-analysis", "status": "not_found", "run_id": rid},
                                status_code=404)
        if _runs.get(rid, {}).get("status") == "running":
            return JSONResponse({"method": "missed-map-en-analysis", "status": "running", "run_id": rid},
                                status_code=409)
        meta = _read_meta(run_dir) or {}
        try:
            A = await asyncio.to_thread(AN.analyze_run, run_dir, rid, meta.get("seed", ""), bool(force))
        except Exception as e:  # noqa: BLE001
            return JSONResponse({"method": "missed-map-en-analysis", "status": "error", "run_id": rid,
                                 "error": f"{type(e).__name__}: {e}"}, status_code=500)
        if part == "full":
            return A
        if part == "step3":
            s3 = A.get("step3") or {}
            return {"run_id": rid, "seed": A.get("seed"), "step3": ({agent: s3.get(agent)} if agent else s3)}
        if part == "maps":
            m = A.get("maps") or {}
            return {"run_id": rid, "seed": A.get("seed"), "maps": ({threshold: m.get(threshold)} if threshold else m)}
        return AN.summarize(A)

    @app.get("/api/missed-map-en/map")
    async def missed_map_en_map(
        map_id: str = Query(..., description="Идентификатор общей карты (= batch_id очереди)"),
        part: str = Query("summary", description="summary | view | requests | file"),
        threshold: str = Query("90"), variant: str = Query("joint", description="joint | union"),
        agent: str = Query(None, description="для part=view: один агент"),
    ):
        """Общая карта по всем сидам (шаг 6)."""
        path = _map_path(re.sub(r"[^0-9-]", "", map_id or ""))
        if not os.path.isfile(path):
            return JSONResponse({"method": "missed-map-en-map", "status": "not_found"}, status_code=404)
        if part == "file":
            return FileResponse(path, media_type="application/gzip", filename=f"map-{map_id}.json.gz")
        C = await asyncio.to_thread(AN.load_map, path)
        if C is None:
            return JSONResponse({"method": "missed-map-en-map", "status": "error"}, status_code=500)
        if part == "requests":
            return {"map_id": map_id, "variant": variant, "threshold": threshold,
                    "requests": ((C.get("maps") or {}).get(variant) or {}).get(threshold)}
        if part == "view":
            v = (C.get("views") or {}).get(threshold) or {}
            return {"map_id": map_id, "threshold": threshold, "view": ({agent: v.get(agent)} if agent else v)}
        return AN.combine_summary(C)

    @app.get("/api/missed-map-en/probe")
    async def missed_map_en_probe(country: str = Query("ie"), language: str = Query("en")):
        """Проверка пула: сколько адресов сейчас отвечают 403. По два запроса с адреса."""
        # if _run_is_active():
        # if _run_is_active() or _suffix_busy():            # [PREFIX] и прогон суффикса тоже
        if _run_is_active() or _pool_busy():              # [INFIX] и суффикса, и префикса
            return JSONResponse({"method": "missed-map-en-probe", "status": "busy",
                                 "note": "идёт прогон; проверка не запускается"}, status_code=409)
        pr = await get_missed_parser_en().probe_pool(country, language)
        pr.update(method="missed-map-en-probe", at=_now_iso())
        return pr
