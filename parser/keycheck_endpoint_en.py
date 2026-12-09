"""
Keycheck EN endpoint v0.1 — проверка ключей на «живость» отдельным модулем (keycheck_en.py).

Решение Andrew 09.12.2026, 22:36: «сделай это отдельным модулем, чтобы не сломать наши парсеры и прочее».
Парсеры, генераторы и их эндпоинты не меняются: запросы уходят через MissedParserEN (тот же пул, темп,
смена соединений, вывод адресов, остановка по сбоям), у экземпляра подменяется только карта —
вместо сломанных вариантов сида отправляются шаги лестницы проверки.

Подключение в main.py (после register_missed_en_endpoint):
    from parser.keycheck_endpoint_en import register_keycheck_en_endpoint
    register_keycheck_en_endpoint(app)

Маршруты:
  POST /api/keycheck-en/job                 {"seed": "...", "name": "..."} → job_id
  POST /api/keycheck-en/keys?job_id=…       {"keys": [...]} или {"b64gz": "<base64 gzip текста, ключ на строку>"}
  GET  /api/keycheck-en/start?job_id=…      запустить (agents=chrome,firefox,gws-wiz; max_steps=40)
  GET  /api/keycheck-en/status?job_id=…     раунд, счётчики вердиктов, ход идущего прохода
  GET  /api/keycheck-en/stop                остановить после текущего прохода
  GET  /api/keycheck-en/result?job_id=…     файл результатов (jsonl.gz): ключ, вердикт, чем подтверждён
  GET  /api/keycheck-en/jobs                список заданий

Папка заданий: KEYCHECK_EN_RUNS_DIR, иначе /var/data/keycheck_en_runs, иначе keycheck_en_runs рядом с проектом;
совпадает или пересекается с папкой суффикса, префикса, инфикса или упущенных — отказ.
Пул адресов один: если идёт прогон или очередь EN-суффикса, префикса, инфикса или упущенных — ответ busy.
Те эндпоинты о проверке не знают: во время проверки их не запускать.
Гео не передаётся (решение Andrew 22:17): country пустой, uule нет.
"""

import asyncio
import base64
import gzip
import json
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

from fastapi import Body, Query
from fastapi.responses import FileResponse, JSONResponse

from parser.keycheck_en import (KEYCHECK_BUILD, ladder, corrected_forms, seed_variants, verdict_for, norm)
from parser.missed_parser_en import MissedParserEN, PARSER_BUILD
from parser.missed_generator_en import MissedQueryEN, SeedAnalysis

ENDPOINT_BUILD = "keycheck_endpoint_en_0.1"
DEFAULT_AGENTS = ("chrome", "firefox", "gws-wiz")
BASE_AGENTS = ("chrome", "firefox")          # агенты карты; остальные идут как доп. агенты парсера
DEFAULT_MAX_STEPS = 40
STEP_RETRY = 1                               # шаг без единого ответа Google повторяется столько раз


# ── папка заданий ──────────────────────────────────────────────────────

def _default_dir(name: str) -> str:
    if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK):
        return f"/var/data/{name}"
    return os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), name)


def _other_dirs() -> Dict[str, str]:
    return {nm: os.path.realpath(os.getenv(env) or _default_dir(d)) for nm, env, d in (
        ("суффикса", "SUFFIX_EN_RUNS_DIR", "suffix_en_runs"), ("префикса", "PREFIX_EN_RUNS_DIR", "prefix_en_runs"),
        ("инфикса", "INFIX_EN_RUNS_DIR", "infix_en_runs"), ("упущенных", "MISSED_EN_RUNS_DIR", "missed_en_runs"))}


def _runs_dir() -> str:
    d = os.path.realpath(os.getenv("KEYCHECK_EN_RUNS_DIR") or _default_dir("keycheck_en_runs"))
    for nm, op in _other_dirs().items():
        if d == op or d.startswith(op + os.sep) or op.startswith(d + os.sep):
            raise RuntimeError(f"папка проверки ключей ({d}) пересекается с папкой прогонов {nm} ({op}); "
                               "задайте KEYCHECK_EN_RUNS_DIR отдельной папкой")
    os.makedirs(d, exist_ok=True)
    return d


def _job_dir(job_id: str) -> str:
    if not job_id or "/" in job_id or ".." in job_id:
        raise ValueError("bad job_id")
    return os.path.join(_runs_dir(), job_id)


# ── занятость пула ─────────────────────────────────────────────────────

def _pool_busy() -> Optional[dict]:
    """Идёт ли что-то из EN-парсеров. Модули только читаются; не подключён — считаем свободным."""
    try:
        from parser import missed_endpoint_en as _m
        b = _m._pool_busy()                                  # суффикс, префикс, инфикс
        if b:
            return b
        if _m._run_is_active():
            return {"parser": "missed-en", "what": "run", "id": _m._current.get("run_id")}
        if _m._batch.get("task") is not None:
            return {"parser": "missed-en", "what": "batch", "id": (_m._batch.get("state") or {}).get("batch_id")}
    except Exception:
        return None
    return None


def _tempo() -> dict:
    try:
        from parser.missed_endpoint_en import _proven_tempo
        return _proven_tempo()
    except Exception:
        return {"stage_pause": (0.35, 0.40), "abort_fail_share": 0.03}


# ── задание ────────────────────────────────────────────────────────────

_state: Dict[str, dict] = {"task": None, "job_id": None, "stop": False, "progress": {}}


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _save_json(path: str, data) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)


def _load_job(job_id: str) -> dict:
    with open(os.path.join(_job_dir(job_id), "job.json"), encoding="utf-8") as f:
        return json.load(f)


def _load_keys(job_id: str) -> List[str]:
    p = os.path.join(_job_dir(job_id), "keys.json")
    if not os.path.exists(p):
        return []
    with open(p, encoding="utf-8") as f:
        return json.load(f)


class _LadderGen:
    """Карта для MissedParserEN на один проход: готовый список запросов-шагов."""

    def __init__(self, seed: str, queries: List[MissedQueryEN]):
        self.seed, self.queries = seed, queries

    def generate(self, seed, **_kw):
        a = SeedAnalysis(seed=self.seed, words=self.seed.split(), word_count=len(self.seed.split()))
        return a, list(self.queries)

    def summary(self, analysis, queries):
        by_type: Dict[str, int] = {}
        for q in queries:
            by_type[q.suffix_type] = by_type.get(q.suffix_type, 0) + 1
        return {"seed": self.seed, "build": KEYCHECK_BUILD, "total_generated": len(queries), "active": len(queries),
                "blocked": 0, "by_type": by_type, "blocked_details": [], "word_count": analysis.word_count}

    def human_session_queries(self, *a, **k):
        return []

    def mobile_block_queries(self, *a, **k):
        return []


def _step_query(kid: int, step_no: int, st, agents: tuple) -> MissedQueryEN:
    return MissedQueryEN(
        query=st.query, suffix_val=str(st.keep), suffix_label=f"kc|{kid}|{step_no}",
        suffix_type="KC_" + ("MID" if st.pos.startswith("mid") else st.pos.upper()), priority=1,
        markers=["keycheck"], cp_override=st.cp, variant=st.pos, is_new_research=True,
        agents=tuple(a for a in agents if a in BASE_AGENTS) or ("chrome",),
        seed_variant=str(kid), morph_kind=st.pos, side=st.pos, variant_text="", cp_tag=f"{st.pos}:{st.keep}")


async def _run_job(job_id: str, agents: tuple, max_steps: int):
    d = _job_dir(job_id)
    job = _load_job(job_id)
    keys = _load_keys(job_id)
    seed = job["seed"]
    variants = seed_variants(seed)
    lad = {i: ladder(k)[:max_steps] for i, k in enumerate(keys)}
    corr = {i: corrected_forms(k, seed, variants) for i, k in enumerate(keys)}
    res_path = os.path.join(d, "results.json")
    res: Dict[str, dict] = {}
    if os.path.exists(res_path):
        with open(res_path, encoding="utf-8") as f:
            res = json.load(f)
    # позиция каждого ключа на лестнице и число повторов шага
    pos = {i: (res.get(str(i)) or {}).get("next_step", 0) for i in range(len(keys))}
    retry = {i: 0 for i in range(len(keys))}
    extra = tuple(a for a in agents if a not in BASE_AGENTS)
    job.update(status="running", started_at=job.get("started_at") or _now(), agents=list(agents), max_steps=max_steps,
               builds={"endpoint": ENDPOINT_BUILD, "keycheck": KEYCHECK_BUILD, "parser": PARSER_BUILD})
    _save_json(os.path.join(d, "job.json"), job)
    rnd = job.get("rounds_done", 0)
    try:
        while not _state["stop"]:
            pending = [i for i in range(len(keys))
                       if (res.get(str(i)) or {}).get("verdict") is None and pos[i] < len(lad[i])]
            if not pending:
                break
            qs = [_step_query(i, pos[i], lad[i][pos[i]], agents) for i in pending]
            prog: dict = {}
            _state["progress"] = {"round": rnd + 1, "keys_in_round": len(pending), "parse": prog}
            parser = MissedParserEN()
            parser.generator = _LadderGen(seed, qs)
            t0 = time.time()
            pr = await parser.parse(seed, country="", language="en", city=None,
                                    include_extra_agents=bool(extra), extra_agents=extra or None,
                                    include_experiments=False, progress=prog, **_tempo())
            answered = set()
            for t in pr.trace:
                lab = str(t.get("suffix_label") or "")
                if not lab.startswith("kc|"):
                    continue
                _, kid_s, step_s = lab.split("|")
                kid = int(kid_s)
                if t.get("status") in ("ok", "empty"):
                    answered.add(kid)
                if (res.get(kid_s) or {}).get("verdict"):
                    continue
                v = verdict_for(keys[kid], t.get("results") or [], corr[kid])
                if v:
                    res[kid_s] = {"verdict": v[0], "form": v[1], "agent": t.get("agent"),
                                  "query": t.get("query_sent"), "cp": t.get("cp_override"),
                                  "step": int(step_s), "pos": lad[kid][int(step_s)].pos, "round": rnd + 1}
            for i in pending:
                if (res.get(str(i)) or {}).get("verdict"):
                    continue
                if i not in answered and retry[i] < STEP_RETRY:
                    retry[i] += 1                          # ни одного ответа Google на шаг — повторить
                    continue
                retry[i] = 0
                pos[i] += 1
                res[str(i)] = {"verdict": None, "next_step": pos[i]}
            rnd += 1
            aborted = (pr.health or {}).get("sequential", {}).get("aborted")
            job.update(rounds_done=rnd, last_round={"round": rnd, "keys": len(pending), "requests": pr.total_queries,
                                                    "errors": pr.error_queries, "seconds": round(time.time() - t0, 1),
                                                    "aborted": aborted})
            _save_json(res_path, res)
            _save_json(os.path.join(d, "job.json"), job)
            if aborted:
                job.update(status="aborted", error=f"проход остановлен по сбоям: {aborted}")
                break
        else:
            job.update(status="stopped")
        if job.get("status") == "running":
            job["status"] = "done"
        # итоговый файл: ключ на строку
        with gzip.open(os.path.join(d, "result.jsonl.gz"), "wt", encoding="utf-8") as f:
            for i, k in enumerate(keys):
                r = res.get(str(i)) or {}
                v = r.get("verdict") or ("unconfirmed" if pos[i] >= len(lad[i]) else "pending")
                f.write(json.dumps({"key": k, "verdict": v, **{x: r.get(x) for x in
                        ("form", "agent", "query", "cp", "step", "pos", "round")}, "steps_total": len(lad[i])},
                        ensure_ascii=False) + "\n")
    except Exception as e:                                  # noqa: BLE001
        job.update(status="error", error=repr(e))
    finally:
        job["finished_at"] = _now()
        job["counts"] = _counts(keys, res, pos, lad)
        _save_json(os.path.join(d, "job.json"), job)
        _state.update(task=None, stop=False)


def _counts(keys, res, pos, lad) -> dict:
    c = {"live": 0, "corrected": 0, "unconfirmed": 0, "pending": 0}
    for i in range(len(keys)):
        v = (res.get(str(i)) or {}).get("verdict")
        if v:
            c[v] = c.get(v, 0) + 1
        elif pos[i] >= len(lad[i]):
            c["unconfirmed"] += 1
        else:
            c["pending"] += 1
    return c


def register_keycheck_en_endpoint(app):

    @app.post("/api/keycheck-en/job")
    async def keycheck_job(body: dict = Body(...)):
        seed = norm(body.get("seed") or "")
        if not seed:
            return JSONResponse({"status": "error", "error": "нужен seed"}, status_code=400)
        job_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-") + "-".join(seed.split())[:40]
        d = _job_dir(job_id)
        os.makedirs(d, exist_ok=True)
        job = {"job_id": job_id, "seed": seed, "name": body.get("name") or "", "created_at": _now(),
               "status": "new", "keys": 0, "build": ENDPOINT_BUILD}
        _save_json(os.path.join(d, "job.json"), job)
        _save_json(os.path.join(d, "keys.json"), [])
        return {"status": "ok", "job_id": job_id}

    @app.post("/api/keycheck-en/keys")
    async def keycheck_keys(job_id: str = Query(...), body: dict = Body(...)):
        try:
            job = _load_job(job_id)
        except Exception:
            return JSONResponse({"status": "error", "error": "нет такого задания"}, status_code=404)
        if job.get("status") not in ("new",):
            return JSONResponse({"status": "error", "error": "ключи добавляются только до запуска"}, status_code=409)
        new = body.get("keys") or []
        if body.get("b64gz"):
            new += gzip.decompress(base64.b64decode(body["b64gz"])).decode("utf-8").splitlines()
        keys = _load_keys(job_id)
        seen = set(keys)
        added = 0
        for k in new:
            k = norm(k)
            if k and k not in seen:
                seen.add(k)
                keys.append(k)
                added += 1
        _save_json(os.path.join(_job_dir(job_id), "keys.json"), keys)
        job["keys"] = len(keys)
        _save_json(os.path.join(_job_dir(job_id), "job.json"), job)
        return {"status": "ok", "added": added, "keys": len(keys)}

    @app.get("/api/keycheck-en/start")
    async def keycheck_start(job_id: str = Query(...), agents: str = Query(",".join(DEFAULT_AGENTS)),
                             max_steps: int = Query(DEFAULT_MAX_STEPS, ge=1, le=200)):
        if _state["task"] is not None:
            return {"status": "busy", "job_id": _state["job_id"], "note": "проверка уже идёт"}
        busy = _pool_busy()
        if busy:
            return {"status": "busy", "busy_by": busy,
                    "note": "идёт прогон или очередь EN-парсера; пул адресов один, проверка не запущена"}
        try:
            job = _load_job(job_id)
        except Exception:
            return JSONResponse({"status": "error", "error": "нет такого задания"}, status_code=404)
        if not job.get("keys"):
            return JSONResponse({"status": "error", "error": "в задании нет ключей"}, status_code=400)
        ag = tuple(a.strip() for a in agents.split(",") if a.strip())
        _state.update(job_id=job_id, stop=False, progress={})
        _state["task"] = asyncio.create_task(_run_job(job_id, ag, max_steps))
        return {"status": "running", "job_id": job_id, "keys": job["keys"], "agents": list(ag), "max_steps": max_steps}

    @app.get("/api/keycheck-en/status")
    async def keycheck_status(job_id: Optional[str] = Query(None)):
        jid = job_id or _state["job_id"]
        if not jid:
            return JSONResponse({"status": "not_found"}, status_code=404)
        try:
            job = _load_job(jid)
        except Exception:
            return JSONResponse({"status": "not_found"}, status_code=404)
        out = dict(job)
        if _state["task"] is not None and _state["job_id"] == jid:
            p = _state.get("progress") or {}
            snap = (p.get("parse") or {}).get("snapshot")
            out["progress"] = {"round": p.get("round"), "keys_in_round": p.get("keys_in_round"),
                               "parse": snap() if callable(snap) else None}
            try:
                keys = _load_keys(jid)
                with open(os.path.join(_job_dir(jid), "results.json"), encoding="utf-8") as f:
                    res = json.load(f)
                c = {"live": 0, "corrected": 0}
                for r in res.values():
                    if r.get("verdict") in c:
                        c[r["verdict"]] += 1
                out["confirmed_so_far"] = c
                out["keys_total"] = len(keys)
            except Exception:
                pass
        return out

    @app.get("/api/keycheck-en/stop")
    async def keycheck_stop():
        if _state["task"] is None:
            return {"status": "idle"}
        _state["stop"] = True
        return {"status": "stopping", "job_id": _state["job_id"], "note": "остановится после текущего прохода"}

    @app.get("/api/keycheck-en/result")
    async def keycheck_result(job_id: str = Query(...)):
        p = os.path.join(_job_dir(job_id), "result.jsonl.gz")
        if not os.path.exists(p):
            return JSONResponse({"status": "not_ready"}, status_code=404)
        return FileResponse(p, media_type="application/gzip", filename=f"{job_id}.keycheck.jsonl.gz")

    @app.get("/api/keycheck-en/jobs")
    async def keycheck_jobs():
        out = []
        for n in sorted(os.listdir(_runs_dir())):
            try:
                j = _load_job(n)
                out.append({k: j.get(k) for k in ("job_id", "seed", "name", "status", "keys", "rounds_done",
                                                  "counts", "created_at", "finished_at")})
            except Exception:
                continue
        return {"jobs": out, "running": _state["job_id"] if _state["task"] is not None else None}
