"""
LM-score EN endpoint v0.1 — /api/lmscore-en: признак «склейка или живая фраза» по открытой матрице GPT-2
(parser/lmscore_en.py; с 0.2 — Llama 3.2 1B). Отдельный модуль (решение Andrew 10.12.2026): парсеры и фильтры не меняются.

  GET  /api/lmscore-en/status            — есть ли модель на диске, загружена ли в память
  POST /api/lmscore-en/load              — скачать (один раз) и загрузить модель в память
  POST /api/lmscore-en/score  {"keys": [...], "connectors": ["", "in", "for", "near"]}  — признаки по ключам (до 2000 за вызов)

Расчёт идёт в отдельном потоке, сервис не блокируется. Модель хранится в LM_MODEL_DIR
(по умолчанию /var/data/models/llama32-1b-onnx); после первой загрузки внешних обращений нет.
"""

import asyncio
import time

from fastapi import Body
from fastapi.responses import JSONResponse

from parser import lmscore_en as lm

# ENDPOINT_BUILD = "lmscore_endpoint_en_0.1"
ENDPOINT_BUILD = "lmscore_endpoint_en_0.2"   # Llama 3.2 1B; connectors в теле запроса ([""] — в ~6 раз быстрее)
MAX_KEYS = 2000


def register_lmscore_en_endpoint(app):

    @app.get("/api/lmscore-en/status")
    async def lmscore_status():
        return {"endpoint": ENDPOINT_BUILD, **lm.status()}

    @app.post("/api/lmscore-en/load")
    async def lmscore_load():
        t0 = time.time()
        try:
            await asyncio.to_thread(lm.load, True)
        except Exception as e:                       # noqa: BLE001
            return JSONResponse({"status": "error", "error": repr(e), **lm.status()}, status_code=500)
        return {"status": "ok", "seconds": round(time.time() - t0, 1), **lm.status()}

    @app.post("/api/lmscore-en/score")
    async def lmscore_score(body: dict = Body(...)):
        keys = [str(k) for k in (body.get("keys") or []) if str(k).strip()]
        if not keys:
            return JSONResponse({"status": "error", "error": "нужен список keys"}, status_code=400)
        if len(keys) > MAX_KEYS:
            return JSONResponse({"status": "error", "error": f"не больше {MAX_KEYS} ключей за вызов"}, status_code=400)
        t0 = time.time()
        try:
            conns = body.get("connectors")
            conns = tuple(str(c).strip() for c in conns) if isinstance(conns, list) and conns else lm.CONNECTORS
            rows = await asyncio.to_thread(lm.score_keys, keys, conns)
        except Exception as e:                       # noqa: BLE001
            return JSONResponse({"status": "error", "error": repr(e), **lm.status()}, status_code=500)
        return {"status": "ok", "build": lm.LMSCORE_BUILD, "keys": len(rows),
                "seconds": round(time.time() - t0, 2), "rows": rows}
