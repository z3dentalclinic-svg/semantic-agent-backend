"""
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

from parser.suffix_parser_en import SuffixParserEN, PARSER_BUILD
from parser.suffix_generator_en import GENERATOR_BUILD

# ENDPOINT_BUILD = "suffix_endpoint_en_0.1"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.2"
# ENDPOINT_BUILD = "suffix_endpoint_en_0.3"
ENDPOINT_BUILD = "suffix_endpoint_en_0.4"

# файлы прогона, которые можно скачать: имя в запросе → имя файла
RUN_FILES = {
    "trace": "trace.jsonl.gz",
    "keywords": "keywords.jsonl.gz",
    "request_log": "request_log.jsonl.gz",
    "summary_by_suffix": "summary_by_suffix.json.gz",
    "summary": "summary.json.gz",
}
_RUN_ID_RE = re.compile(r"^\d{8}-\d{6}-[a-z0-9-]{1,40}$")

_parser: Optional[SuffixParserEN] = None
_runs: dict = {}            # run_id → состояние прогона (в памяти процесса)
_current: dict = {"run_id": None, "task": None}


def get_suffix_parser_en() -> SuffixParserEN:
    global _parser
    if _parser is None:
        _parser = SuffixParserEN(lang="en")
    return _parser


def _runs_dir() -> str:
    d = os.getenv("SUFFIX_EN_RUNS_DIR")
    if not d:
        if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
            d = "/var/data/suffix_en_runs"
        else:
            d = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "suffix_en_runs")
    os.makedirs(d, exist_ok=True)
    return d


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
AGENT_TAB_ORDER = ("chrome", "firefox", "safari", "opera", "chrome-omni", "gws-wiz", "chrome-phone")   # v0.4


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
                 status: Optional[str], q: Optional[str], kw: Optional[str], offset: int, limit: int) -> dict:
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
        "method": "suffix-map-en-digest", "run_id": S.get("run_id"), "seed": S.get("seed"),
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
        "method": "suffix-map-en",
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
        result = await get_suffix_parser_en().parse(progress=state["progress"], **parse_kwargs)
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


def register_suffix_en_endpoint(app: FastAPI):
    """Register /api/suffix-map-en (+ /status, /file) on the FastAPI app"""

    @app.get("/api/suffix-map-en")
    async def suffix_map_en_start(
        seed: str = Query(..., description="Сид на английском"),
        country: str = Query("ie", description="Код страны (gl)"),
        language: str = Query("en", description="Язык (hl)"),
        city: str = Query(None, description="Город для uule; None = Dublin"),
        include_base: bool = Query(True, description="Базовая карта (A, B, C, D, E, SD, SDL, TRG)"),
        include_triggers: bool = Query(True, description="Блок TRG"),
        include_morph: bool = Query(True, description="Блок MORPH"),
        include_experiments: bool = Query(True, description="X_PQ, X_ZP, X_YEAR, X_JOIN и биграммы"),
        include_human: bool = Query(True, description="Блок «человеческая сессия»"),
        include_mobile: bool = Query(True, description="Блок «мобильный»"),
        include_extra_agents: bool = Query(True, description="Агенты safari, opera, chrome-omni, gws-wiz, chrome-phone на всей карте"),
        extra_agents: str = Query(None, description="Свой список доп. агентов через запятую вместо стандартного"),
    ):
        """Запускает прогон в фоне и сразу отвечает. Состояние — /api/suffix-map-en/status."""
        seed_clean = (seed or "").strip()
        if not seed_clean:
            return JSONResponse({"method": "suffix-map-en", "status": "error", "error": "empty seed"}, status_code=400)

        running = _current["run_id"]
        if running and _runs.get(running, {}).get("status") == "running":
            st = _runs[running]
            return {"method": "suffix-map-en", "status": "busy", "run_id": running, "seed": st["meta"]["seed"],
                    "elapsed_s": round(time.time() - st["started_ts"], 1),
                    "note": "уже идёт прогон; новый не запущен"}

        agents = None
        if extra_agents is not None:
            agents = tuple(a.strip() for a in extra_agents.split(",") if a.strip())

        params = {
            "country": country, "language": language, "city": city,
            "include_base": include_base, "include_triggers": include_triggers, "include_morph": include_morph,
            "include_experiments": include_experiments, "include_human": include_human,
            "include_mobile": include_mobile, "include_extra_agents": include_extra_agents,
            "extra_agents": list(agents) if agents is not None else None,
        }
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
        )
        _runs[run_id] = {"status": "running", "phase": "parsing", "meta": meta, "progress": {},
                         "started_ts": time.time(), "summary": None, "error": None}
        _current["run_id"] = run_id
        _current["task"] = asyncio.create_task(_execute(run_id, run_dir, meta, parse_kwargs))
        return {"method": "suffix-map-en", "status": "running", "run_id": run_id, "seed": seed_clean,
                "params": params, "builds": meta["builds"]}

    @app.get("/api/suffix-map-en/status")
    async def suffix_map_en_status(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
        full: int = Query(1, description="1 = у завершённого прогона отдать результат целиком, 0 = только состояние"),
    ):
        rid = run_id or _latest_run_id()
        if not rid:
            return JSONResponse({"method": "suffix-map-en", "status": "not_found", "note": "прогонов ещё не было"},
                                status_code=404)
        run_dir = _run_path(rid)
        if run_dir is None:
            return JSONResponse({"method": "suffix-map-en", "status": "error", "error": "bad run_id"}, status_code=400)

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
                return {"method": "suffix-map-en", "status": "running", "phase": st["phase"], "run_id": rid,
                        "seed": st["meta"]["seed"], "elapsed_s": round(time.time() - st["started_ts"], 1),
                        "progress": snap}
            if st["status"] == "error":
                return {"method": "suffix-map-en", "status": "error", "run_id": rid, "seed": st["meta"]["seed"],
                        "error": st["error"]}
            if st["summary"] is not None:
                if full:
                    return st["summary"]
                return {"method": "suffix-map-en", "status": "done", "run_id": rid, "seed": st["meta"]["seed"],
                        "total": st["summary"]["total"], "counts": st["summary"]["counts"],
                        "files": st["summary"].get("files")}

        # прогона нет в памяти (сервер перезапускался) — читаем с диска
        meta = _read_meta(run_dir)
        if meta is None:
            return JSONResponse({"method": "suffix-map-en", "status": "not_found", "run_id": rid}, status_code=404)
        if meta.get("status") == "running":
            return {"method": "suffix-map-en", "status": "interrupted", "run_id": rid, "seed": meta.get("seed"),
                    "note": "сервер был перезапущен во время прогона; результат не сохранён"}
        if meta.get("status") == "error":
            return {"method": "suffix-map-en", "status": "error", "run_id": rid, "seed": meta.get("seed"),
                    "error": meta.get("error")}
        if not full:
            return {"method": "suffix-map-en", "status": "done", "run_id": rid, "seed": meta.get("seed"),
                    "total": meta.get("total_keywords"), "total_queries": meta.get("total_queries")}
        path = os.path.join(run_dir, RUN_FILES["summary"])
        try:
            def _load():
                with gzip.open(path, "rt", encoding="utf-8") as f:
                    return json.load(f)
            return await asyncio.to_thread(_load)
        except Exception as e:  # noqa: BLE001
            return JSONResponse({"method": "suffix-map-en", "status": "error", "run_id": rid,
                                 "error": f"summary не прочитан: {type(e).__name__}"}, status_code=500)

    @app.get("/suffix-en")
    async def suffix_map_en_page():
        """Стенд suffix_en.html с самого сервера (вход — cookie владельца, как у остальных страниц)."""
        path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "static", "suffix_en.html")
        if not os.path.isfile(path):
            return JSONResponse({"method": "suffix-map-en", "status": "not_found", "note": "static/suffix_en.html"},
                                status_code=404)
        return FileResponse(path, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})

    @app.get("/api/suffix-map-en/digest")
    async def suffix_map_en_digest(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
    ):
        """Короткая сводка завершённого прогона."""
        rid = run_id or _latest_run_id()
        run_dir = _run_path(rid) if rid else None
        if run_dir is None:
            return JSONResponse({"method": "suffix-map-en", "status": "error", "error": "bad run_id"}, status_code=400)
        st = _runs.get(rid)
        if st is not None and st["status"] == "running":
            return {"method": "suffix-map-en-digest", "status": "running", "run_id": rid}
        try:
            if st is not None and st.get("summary") is not None:
                summary = st["summary"]
            else:
                summary = await asyncio.to_thread(_load_summary, run_dir)
            return await asyncio.to_thread(_build_digest, summary)
        except FileNotFoundError:
            return JSONResponse({"method": "suffix-map-en", "status": "not_found", "run_id": rid}, status_code=404)
        except Exception as e:  # noqa: BLE001
            return JSONResponse({"method": "suffix-map-en", "status": "error", "run_id": rid,
                                 "error": f"{type(e).__name__}: {e}"}, status_code=500)

    @app.get("/api/suffix-map-en/trace")
    async def suffix_map_en_trace(
        run_id: str = Query(None, description="Идентификатор прогона; не указан — последний"),
        agent: str = Query(None, description="chrome | firefox | safari | opera | chrome-omni | gws-wiz | youtube | gws-wiz-serp"),
        suffix_type: str = Query(None, description="A, B, C, D, E, SD, SDL, TRG, M_E, X_PQ …"),
        structure: str = Query(None, description="Часть названия структуры"),
        status: str = Query(None, description="ok | empty | rate_limit | failed | blocked"),
        q: str = Query(None, description="Текст в запросе, лейбле или подсказках"),
        kw: str = Query(None, description="Точный ключ в ответе"),
        offset: int = Query(0, ge=0),
        limit: int = Query(200, ge=1, le=1000),
    ):
        """Выборка записей трейса с сервера."""
        rid = run_id or _latest_run_id()
        run_dir = _run_path(rid) if rid else None
        if run_dir is None:
            return JSONResponse({"method": "suffix-map-en", "status": "error", "error": "bad run_id"}, status_code=400)
        path = os.path.join(run_dir, RUN_FILES["trace"])
        if not os.path.isfile(path):
            return JSONResponse({"method": "suffix-map-en", "status": "not_found", "run_id": rid}, status_code=404)
        t0 = time.time()
        out = await asyncio.to_thread(_trace_query, path, agent or None, suffix_type or None, structure or None,
                                      status or None, q or None, kw or None, offset, limit)
        out.update({"method": "suffix-map-en-trace", "run_id": rid, "time_ms": round((time.time() - t0) * 1000)})
        return out

    @app.get("/api/suffix-map-en/file")
    async def suffix_map_en_file(
        run_id: str = Query(..., description="Идентификатор прогона"),
        name: str = Query("trace", description="trace | keywords | request_log | summary_by_suffix | summary"),
    ):
        run_dir = _run_path(run_id)
        fname = RUN_FILES.get(name)
        if run_dir is None or fname is None:
            return JSONResponse({"method": "suffix-map-en", "status": "error", "error": "bad run_id or name"},
                                status_code=400)
        path = os.path.join(run_dir, fname)
        if not os.path.isfile(path):
            return JSONResponse({"method": "suffix-map-en", "status": "not_found", "run_id": run_id, "name": name},
                                status_code=404)
        return FileResponse(path, media_type="application/gzip", filename=f"{run_id}.{fname}")
