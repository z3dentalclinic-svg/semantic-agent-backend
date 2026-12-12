"""
Goldcheck EN endpoint v0.1 — перепроверка эталонных ключей по всем агентам Google и Bing (см. goldcheck_en.py).

Маршруты:
  POST /api/goldcheck-en/job     {"seed": "...", "name": "...", "keys": [...], "labels": {"ключ": "P|N|B|U", …}}
                                 → job_id (ключей не больше MAX_KEYS)
  GET  /api/goldcheck-en/start?job_id=…&agents=chrome,firefox,…,bing,bing-us
  GET  /api/goldcheck-en/status  ход идущего задания
  GET  /api/goldcheck-en/stop    остановить (после текущих запросов)
  GET  /api/goldcheck-en/result?job_id=…   результат (json)
  GET  /api/goldcheck-en/jobs    список заданий

Пул адресов один: если идёт прогон EN-парсера или проверка ключей (keycheck) — ответ busy, задание не стартует.
Папка заданий: GOLDCHECK_EN_RUNS_DIR, иначе /var/data/goldcheck_en_runs.
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from typing import Dict, Optional

from fastapi import Body, Query
from fastapi.responses import JSONResponse

from parser.goldcheck_en import GOLDCHECK_BUILD, ALL_AGENTS, run_goldcheck
from parser.keycheck_en import norm

# ENDPOINT_BUILD = "goldcheck_endpoint_en_0.1"   # ← до 12.12.2026 02:00 (без режимов)
# ENDPOINT_BUILD = "goldcheck_endpoint_en_0.2"   # ← до 12.12.2026 03:00 (без режима geo)
# ENDPOINT_BUILD = "goldcheck_endpoint_en_0.3"   # ← до 12.12.2026 04:00 (без режима tracer)
ENDPOINT_BUILD = "goldcheck_endpoint_en_0.4"
MAX_KEYS = 2000

_state: Dict[str, object] = {"task": None, "job_id": None, "progress": {}, "stop": {"stop": False}}


def _runs_dir() -> str:
    d = os.getenv("GOLDCHECK_EN_RUNS_DIR")
    if not d:
        d = "/var/data/goldcheck_en_runs" if os.path.isdir("/var/data") and os.access("/var/data", os.W_OK) else \
            os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "goldcheck_en_runs")
    os.makedirs(d, exist_ok=True)
    return d


def _jdir(job_id: str) -> str:
    if not job_id or "/" in job_id or ".." in job_id:
        raise ValueError("bad job_id")
    return os.path.join(_runs_dir(), job_id)


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _save(path: str, data) -> None:
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)


def _load(path: str):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _pool_busy() -> Optional[dict]:
    """Занят ли пул: EN-парсеры (через keycheck) или сама проверка ключей. Модули только читаются."""
    try:
        from parser import keycheck_endpoint_en as kc
        b = kc._pool_busy()
        if b:
            return b
        if kc._state.get("task") is not None:
            return {"parser": "keycheck-en", "what": "job", "id": kc._state.get("job_id")}
    except Exception:
        return None
    return None


async def _run(job_id: str, agents: tuple, modes: tuple = ("everyword",)):
    d = _jdir(job_id)
    job = _load(os.path.join(d, "job.json"))
    keys = _load(os.path.join(d, "keys.json"))
    job.update(status="running", started_at=_now(), agents=list(agents), modes=list(modes),
               builds={"endpoint": ENDPOINT_BUILD, "goldcheck": GOLDCHECK_BUILD})
    _save(os.path.join(d, "job.json"), job)
    try:
        from utils.proxy_pool import ProxyPool
        proxies = ProxyPool.get_all_proxies()
    except Exception:
        proxies = []
    job["proxies"] = len(proxies)
    try:
        res = await run_goldcheck(keys, job["seed"], agents, proxies, _state["progress"], _state["stop"], modes)
        res["labels"] = job.get("labels") or {}
        _save(os.path.join(d, "result.json"), res)
        job.update(status="stopped" if _state["stop"].get("stop") else "done", seconds=res["seconds"],
                   requests=res["requests"])
    except Exception as e:                                  # noqa: BLE001
        job.update(status="error", error=repr(e))
    finally:
        job["finished_at"] = _now()
        _save(os.path.join(d, "job.json"), job)
        _state.update(task=None)


def register_goldcheck_en_endpoint(app):

    @app.post("/api/goldcheck-en/job")
    async def goldcheck_job(body: dict = Body(...)):
        seed = norm(body.get("seed") or "")
        keys = list(dict.fromkeys(norm(k) for k in (body.get("keys") or []) if norm(k)))
        if not seed or not keys:
            return JSONResponse({"status": "error", "error": "нужны seed и keys"}, status_code=400)
        if len(keys) > MAX_KEYS:
            return JSONResponse({"status": "error", "error": f"не больше {MAX_KEYS} ключей"}, status_code=400)
        job_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-") + "-".join(seed.split())[:40]
        d = _jdir(job_id)
        os.makedirs(d, exist_ok=True)
        labels = {norm(k): v for k, v in (body.get("labels") or {}).items()}
        _save(os.path.join(d, "keys.json"), keys)
        _save(os.path.join(d, "job.json"), {"job_id": job_id, "seed": seed, "name": body.get("name") or "",
                                            "keys": len(keys), "labels": labels, "status": "new",
                                            "created_at": _now(), "build": ENDPOINT_BUILD})
        return {"status": "ok", "job_id": job_id, "keys": len(keys)}

    @app.get("/api/goldcheck-en/start")
    async def goldcheck_start(job_id: str = Query(...), agents: str = Query(",".join(ALL_AGENTS)),
                              modes: str = Query("everyword", description="everyword,prefix,space,geo,tracer")):
        if _state["task"] is not None:
            return {"status": "busy", "job_id": _state["job_id"], "note": "перепроверка уже идёт"}
        busy = _pool_busy()
        if busy:
            return {"status": "busy", "busy_by": busy, "note": "пул адресов занят; перепроверка не запущена"}
        try:
            job = _load(os.path.join(_jdir(job_id), "job.json"))
        except Exception:
            return JSONResponse({"status": "error", "error": "нет такого задания"}, status_code=404)
        ag = tuple(a.strip() for a in agents.split(",") if a.strip() in ALL_AGENTS)
        if not ag:
            return JSONResponse({"status": "error", "error": f"агенты: {','.join(ALL_AGENTS)}"}, status_code=400)
        _state.update(job_id=job_id, progress={}, stop={"stop": False})
        # md = tuple(m.strip() for m in modes.split(",") if m.strip() in ("everyword", "prefix", "space")) or ("everyword",)   # v0.2
        # md = tuple(m.strip() for m in modes.split(",") if m.strip() in ("everyword", "prefix", "space", "geo")) or ("everyword",)   # v0.3
        md = tuple(m.strip() for m in modes.split(",") if m.strip() in ("everyword", "prefix", "space", "geo", "tracer")) or ("everyword",)
        _state["task"] = asyncio.create_task(_run(job_id, ag, md))
        return {"status": "running", "job_id": job_id, "keys": job["keys"], "agents": list(ag), "modes": list(md)}

    @app.get("/api/goldcheck-en/status")
    async def goldcheck_status(job_id: Optional[str] = Query(None)):
        jid = job_id or _state["job_id"]
        if not jid:
            return {"status": "idle"}
        try:
            job = _load(os.path.join(_jdir(jid), "job.json"))
        except Exception:
            return JSONResponse({"status": "not_found"}, status_code=404)
        job.pop("labels", None)
        if _state["task"] is not None and _state["job_id"] == jid:
            job["progress"] = _state["progress"]
        return job

    @app.get("/api/goldcheck-en/stop")
    async def goldcheck_stop():
        if _state["task"] is None:
            return {"status": "idle"}
        _state["stop"]["stop"] = True
        return {"status": "stopping", "job_id": _state["job_id"]}

    @app.get("/api/goldcheck-en/result")
    async def goldcheck_result(job_id: str = Query(...)):
        p = os.path.join(_jdir(job_id), "result.json")
        if not os.path.exists(p):
            return JSONResponse({"status": "not_ready"}, status_code=404)
        return _load(p)

    @app.get("/api/goldcheck-en/jobs")
    async def goldcheck_jobs():
        out = []
        for n in sorted(os.listdir(_runs_dir())):
            try:
                j = _load(os.path.join(_jdir(n), "job.json"))
                out.append({k: j.get(k) for k in ("job_id", "seed", "name", "status", "keys", "created_at",
                                                  "finished_at", "seconds")})
            except Exception:
                continue
        return {"jobs": out, "running": _state["job_id"] if _state["task"] is not None else None}
