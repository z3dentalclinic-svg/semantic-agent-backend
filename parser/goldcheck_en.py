"""
Goldcheck EN v0.1 — перепроверка эталонных ключей (разметка Andrew) подсказками Google и Bing по всем агентам.

Решение Andrew 12.12.2026, 00:26: «прогоняй и через Bing, и через Google, и через другие агенты, чтобы точно
убедиться, что всё работает правильно». Задача — для небольшого набора ключей (сотни) получить независимые
свидетельства «живой / синтетика» и сверить их с ручной разметкой.

Отдельный модуль: парсеры, генераторы, keycheck_en и их эндпоинты не меняются. Из них только читается:
  • keycheck_en      — лестница шагов (ladder, word_steps), слова сида (seed_variants, seed_tokens), вердикт;
  • suffix_parser_en — запрос подсказок Google с разбором типов и подтипов (fetch_suggestions_ex),
                       параметры и User-Agent агентов (EXTRA_AGENT_PARAMS, EXTRA_AGENT_WIRE);
  • utils.proxy_pool — список адресов.

Агенты:
  Google: chrome, firefox, gws-wiz, safari, opera, chrome-omni, chrome-phone — те же client=, параметры и
          User-Agent, что в парсерах; гео не передаётся (как в keycheck: существует ли запрос вообще).
  Bing:   bing (osjson.aspx, рынок en-IE) и bing-us (рынок en-US). Типов подсказок Bing не отдаёт.

Что считается по каждому ключу и агенту (правило «каждое слово», как в keycheck v0.2):
  • для каждого слова ключа, кроме слов сида, идёт лестница L-2, L-1, половина, 1, 0 букв (keycheck_en.word_steps);
  • слово подтверждено агентом, если на каком-то шаге агент вернул сам ключ (или его правильное написание);
  • ключ подтверждён агентом, если подтверждены все его слова; в ключе только слова сида — шаги по всему ключу
    (keycheck_en.ladder), подтверждён по первому шагу, вернувшему ключ;
  • для Google при подтверждении пишется тип и подтипы той подсказки, которой вернулся ключ (QUERY / TAIL …).
Итог по ключу: число агентов Google и Bing, подтвердивших ключ, и типы Google.
"""

import asyncio
import json
import random
import time
from typing import Dict, List, Optional

import httpx

from parser.keycheck_en import ladder, word_steps, seed_variants, seed_tokens, corrected_forms, verdict_for, norm

# GOLDCHECK_BUILD = "goldcheck_en_0.1"   # ← до 12.12.2026 02:00 (только «каждое слово», все слова)
# GOLDCHECK_BUILD = "goldcheck_en_0.2"   # ← до 12.12.2026 03:00 (без режима geo)
# GOLDCHECK_BUILD = "goldcheck_en_0.3"   # ← до 12.12.2026 04:00 (без режима tracer)
GOLDCHECK_BUILD = "goldcheck_en_0.4"
# v0.4 режим tracer (изотопная метка, совет ChatGPT 12.12): между головой ключа и первой буквой хвоста вставляем
# случайную метку из 4 согласных. Метки нет ни в одном логе, значит, если Google вернёт «голова + метка + тот же хвост»,
# хвост приклеивается к последнему фрагменту ввода независимо от головы (механизм Mitra & Craswell 2015).
TRACER_MARKS = 3
# v0.3 режим geo: тот же естественный набор (prefix) из трёх «систем отсчёта» — gl=ie, us, gb.
# Живой запрос из лога не зависит от наблюдателя; склейка «начало + местный хвост» (подтип 671) — зависит.
GEO_FRAMES = ("ie", "us", "gb")

GOOGLE_AGENTS = ("chrome", "firefox", "gws-wiz", "safari", "opera", "chrome-omni", "chrome-phone")
BING_AGENTS = {"bing": "en-IE", "bing-us": "en-US"}
ALL_AGENTS = GOOGLE_AGENTS + tuple(BING_AGENTS)

PAUSE_SEC = (0.35, 0.40)          # пауза перед запросом на одном адресе (темп EN-прогонов)
PER_IP = 1                        # одновременных запросов на адрес (меньше, чем в парсерах: набор маленький)
MAX_TRIES = 3                     # запрос без ответа (429, сеть, 5xx) — повтор с другого адреса
BING_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
           "Chrome/120.0.0.0 Safari/537.36 Edg/120.0.0.0")


def _wire(agent: str):
    """→ (client=, семейство User-Agent, доп. параметры) для агента Google — как в suffix_parser_en."""
    from parser.suffix_parser_en import EXTRA_AGENT_PARAMS, EXTRA_AGENT_WIRE
    client, fam = EXTRA_AGENT_WIRE.get(agent, (agent, None))
    return client, fam, dict(EXTRA_AGENT_PARAMS.get(agent) or {})


def parse_bing(text: str) -> Optional[List[str]]:
    """osjson.aspx → ["q", ["s1", "s2", …], …]; None — ответ не разобран."""
    try:
        data = json.loads(text)
    except Exception:
        return None
    if isinstance(data, list) and len(data) > 1 and isinstance(data[1], list):
        return [str(s) for s in data[1] if isinstance(s, str)]
    return None


class _Fetcher:
    """Запросы через пул адресов: на каждом адресе свой httpx-клиент, PER_IP одновременных, пауза PAUSE_SEC."""

    def __init__(self, proxies: List[Optional[str]]):
        from parser.suffix_parser_en import SuffixParserEN
        self.sp = SuffixParserEN()
        self.proxies = proxies or [None]
        self.clients: Dict[int, httpx.AsyncClient] = {}
        self.sems = {i: asyncio.Semaphore(PER_IP) for i in range(len(self.proxies))}
        self.rr = 0
        self.stats: Dict[str, int] = {}

    def _next_ip(self) -> int:
        self.rr = (self.rr + 1) % len(self.proxies)
        return self.rr

    def _client(self, i: int) -> httpx.AsyncClient:
        if i not in self.clients:
            p = self.proxies[i]
            self.clients[i] = httpx.AsyncClient(proxy=p) if p else httpx.AsyncClient()
        return self.clients[i]

    async def close(self):
        for c in self.clients.values():
            try:
                await c.aclose()
            except Exception:
                pass

    async def one(self, agent: str, query: str, cp: int, country: str = "") -> dict:
        """→ {"status": ok|empty|fail, "results": [...], "meta": [[тип, подтипы, релевантность], …]}"""
        last = "fail"
        for _ in range(MAX_TRIES):
            i = self._next_ip()
            async with self.sems[i]:
                await asyncio.sleep(random.uniform(*PAUSE_SEC))
                c = self._client(i)
                if agent in BING_AGENTS:
                    try:
                        r = await c.get("https://www.bing.com/osjson.aspx",
                                        params={"query": query, "market": BING_AGENTS[agent]},
                                        headers={"User-Agent": BING_UA, "Accept-Language": "en"}, timeout=10.0)
                        # st = "ok" if r.status_code == 200 else f"http_{r.status_code}"   # v0.1: 204 считался сбоем
                        # res = parse_bing(r.text) if r.status_code == 200 else None
                        st = "ok" if r.status_code in (200, 204) else f"http_{r.status_code}"
                        res = (parse_bing(r.text) if r.status_code == 200 else []) if st == "ok" else None
                        if res is None and st == "ok":
                            st = "parse_error"
                    except Exception as e:                       # noqa: BLE001
                        st, res = f"error:{type(e).__name__}", None
                    self.stats[f"{agent}:{st}"] = self.stats.get(f"{agent}:{st}", 0) + 1
                    if res is not None:
                        return {"status": "ok" if res else "empty", "results": res, "meta": []}
                    last = st
                    continue
                client, fam, params = _wire(agent)
                res, st, _code = await self.sp.fetch_suggestions_ex(query, country, "en", c, client, cp,
                                                                    extra_params=params or None, ua_family=fam)
                self.stats[f"{agent}:{st}"] = self.stats.get(f"{agent}:{st}", 0) + 1
                if st in ("ok", "empty"):
                    return {"status": st, "results": list(res), "meta": list(getattr(res, "meta", []) or [])}
                last = st
        return {"status": "fail", "last": last, "results": [], "meta": []}


def _hit_meta(key_forms: List[str], results: List[str], meta: list):
    for i, r in enumerate(results):
        if norm(r) in key_forms:
            m = meta[i] if i < len(meta) else None
            return {"type": m[0] if m else None, "subtypes": m[1] if m else None}
    return {"type": None, "subtypes": None}


def _short(w: str) -> bool:
    t = "".join(ch for ch in w if ch.isalnum())
    return len(t) <= 2 or t.isdigit()


async def check_key(f: _Fetcher, key: str, seed: str, agent: str, stok: set, variants: List[str],
                    skip_short: bool = True) -> dict:
    """Проверка одного ключа одним агентом по правилу «каждое слово». Слова идут параллельно, шаги — по порядку."""
    corr = corrected_forms(key, seed, variants)
    forms = [norm(key)] + corr
    plan = word_steps(key, stok)
    words = norm(key).split()
    # v0.2: слова из 1–2 знаков и числа отдельно не проверяются (номер модели, «i», «a», «to»): без них Google
    # ключ не достроит никогда, их подтверждают соседние слова. Было (v0.1): проверялись все слова, кроме сида.
    if skip_short:
        plan = {wi: st for wi, st in plan.items() if not _short(words[wi])}

    async def word(steps) -> dict:
        sent, fails = 0, 0
        for st in steps:
            r = await f.one(agent, st.query, st.cp)
            sent += 1
            if r["status"] == "fail":
                fails += 1
                continue
            v = verdict_for(key, r["results"], corr)
            if v:
                return {"ok": True, "how": v[0], "query": st.query, "cp": st.cp, "keep": st.keep, "sent": sent,
                        **_hit_meta(forms, r["results"], r["meta"])}
        return {"ok": False, "sent": sent, "fails": fails}

    if not plan:                                           # только слова сида — шаги по всему ключу
        w = await word(ladder(key)[:5])
        v = "live" if w["ok"] else ("no_answer" if w.get("fails", 0) == w.get("sent", 0) else "unconfirmed")
        return {"verdict": v, "seed_only": True, "words": {"*": w},
                "type": w.get("type"), "subtypes": w.get("subtypes"), "sent": w["sent"]}
    res = await asyncio.gather(*[word(steps) for steps in plan.values()])
    out = {words[wi]: r for wi, r in zip(plan.keys(), res)}
    ok = all(r["ok"] for r in res)
    failed_all = all((not r["ok"]) and r.get("fails", 0) == r.get("sent", 0) for r in res)
    types = [r.get("type") for r in res if r["ok"]]
    return {"verdict": "live" if ok else ("no_answer" if failed_all else "unconfirmed"),
            "words": out, "type": "QUERY" if types and all(t == "QUERY" for t in types) else (types[0] if types else None),
            "types": types, "sent": sum(r["sent"] for r in res)}


def prefix_steps(key: str) -> List[str]:
    """v0.2 «естественный набор» (совет ChatGPT 12.12): ключ печатается слева направо, как человек;
    на каждом слове — пробел после предыдущего, 1 буква, 2 буквы, половина слова. Ничего не вставляем."""
    w = norm(key).split()
    out: List[str] = []
    for j in range(1, len(w)):
        left = " ".join(w[:j])
        nxt = w[j]
        cands = [left + " "] + [left + " " + nxt[:k] for k in (1, 2, max(3, len(nxt) // 2), len(nxt) - 1) if 0 < k < len(nxt)]
        for c in cands:
            if c not in out and len(c) < len(norm(key)):
                out.append(c)
    return out


async def prefix_recovery(f: _Fetcher, key: str, agent: str, country: str = "") -> dict:
    """С какой доли набранного ключа Google впервые показывает его целиком (и на какой позиции, с каким типом).
    → {"found": bool, "frac": доля символов, "pos": позиция 1…, "type", "subtypes", "sent"}"""
    k = norm(key)
    sent = 0
    for q in prefix_steps(k):
        # r = await f.one(agent, q, len(q))   # v0.2: без gl
        r = await f.one(agent, q, len(q), country)
        sent += 1
        if r["status"] == "fail":
            continue
        rs = [norm(x) for x in r["results"]]
        if k in rs:
            i = rs.index(k)
            m = r["meta"][i] if i < len(r["meta"]) else None
            return {"found": True, "frac": round(len(q.rstrip()) / len(k), 3), "prefix": q, "pos": i + 1,
                    "type": m[0] if m else None, "subtypes": m[1] if m else None, "sent": sent}
    return {"found": False, "sent": sent}


async def space_probe(f: _Fetcher, key: str, agent: str) -> dict:
    """Ключ + пробел (совет Gemini 12.12): живой ключ — сам по себе основа для продолжений.
    → {"exact": есть ли сам ключ, "ext": сколько подсказок продолжают ключ, "n": всего подсказок, "type": тип ключа}"""
    k = norm(key)
    q = k + " "
    r = await f.one(agent, q, len(q))
    rs = [norm(x) for x in r["results"]]
    ext = sum(1 for x in rs if x.startswith(k + " "))
    t = None
    if k in rs:
        i = rs.index(k)
        t = (r["meta"][i] if i < len(r["meta"]) else [None])[0]
    return {"status": r["status"], "exact": k in rs, "ext": ext, "n": len(rs), "type": t}


def tracer_split(key: str):
    """Голова и хвост для метки: хвост — последнее слово; если оно из 1–2 знаков (dublin 1, gresham or) — два последних."""
    w = norm(key).split()
    if len(w) < 2:
        return None
    n = 2 if (len(w[-1]) <= 2 and len(w) >= 3) else 1
    return w[:-n], w[-n:]


def _marks(key: str, k: int) -> List[str]:
    import zlib
    rnd = random.Random(zlib.crc32(norm(key).encode("utf-8")))
    cons = "bcdfghjklmnpqrstvwxz"
    return ["".join(rnd.choice(cons) for _ in range(4)) for _ in range(k)]


async def tracer(f: _Fetcher, key: str, agent: str, country: str = "") -> dict:
    """→ {"tail", "hit0": ключ есть при вводе «голова + первая буква хвоста», "C": доля меток, с которыми Google
    вернул «голова + метка + хвост», "dropped": доля, где Google выкинул метку и вернул сам ключ, "sent"}"""
    sp = tracer_split(key)
    if not sp:
        return {"skipped": True}
    head, tail = sp
    k = norm(key)
    tail_s = " ".join(tail)
    first = tail[0][0]
    sent = 0
    r0 = await f.one(agent, " ".join(head + [first]), len(" ".join(head + [first])), country)
    sent += 1
    hit0 = k in [norm(x) for x in r0["results"]]
    tr, dr, answered = 0, 0, 0
    for m in _marks(k, TRACER_MARKS):
        q = " ".join(head + [m, first])
        r = await f.one(agent, q, len(q), country)
        sent += 1
        if r["status"] == "fail":
            continue
        answered += 1
        rs = [norm(x) for x in r["results"]]
        if any(m in x.split() and x.endswith(" " + tail_s) for x in rs):
            tr += 1
        elif k in rs:
            dr += 1
    return {"tail": tail_s, "hit0": hit0, "C": round(tr / answered, 3) if answered else None,
            "dropped": round(dr / answered, 3) if answered else None, "answered": answered, "sent": sent}


async def run_goldcheck(keys: List[str], seed: str, agents: tuple, proxies: List[Optional[str]],
                        progress: Optional[dict] = None, stop: Optional[dict] = None,
                        modes: tuple = ("everyword",)) -> dict:
    variants = seed_variants(seed)
    stok = seed_tokens(seed, variants)
    f = _Fetcher(proxies)
    out: Dict[str, dict] = {k: {} for k in keys}
    done = 0
    total = len(keys) * len(agents)
    t0 = time.time()
    try:
        async def one(k, a):
            nonlocal done
            if stop and stop.get("stop"):
                return
            try:
                if "everyword" in modes:
                    out[k][a] = await check_key(f, k, seed, a, stok, variants)
                else:
                    out[k][a] = {}
                if "prefix" in modes and a in GOOGLE_AGENTS:
                    out[k][a]["prefix"] = await prefix_recovery(f, k, a)
                if "space" in modes:
                    out[k][a]["space"] = await space_probe(f, k, a)
                if "geo" in modes and a in GOOGLE_AGENTS:
                    out[k][a]["geo"] = {c: await prefix_recovery(f, k, a, c) for c in GEO_FRAMES}
                if "tracer" in modes and a in GOOGLE_AGENTS:
                    out[k][a]["tracer"] = await tracer(f, k, a)
            except Exception as e:                          # noqa: BLE001
                out[k][a] = {"verdict": "error", "error": repr(e)}
            done += 1
            if progress is not None:
                progress.update(done=done, total=total, seconds=round(time.time() - t0, 1), requests=dict(f.stats))
        # агенты по очереди (как SEQUENTIAL_AGENTS в парсерах), ключи агента — параллельно по адресам
        for a in agents:
            if stop and stop.get("stop"):
                break
            if progress is not None:
                progress["agent"] = a
            await asyncio.gather(*[one(k, a) for k in keys])
    finally:
        await f.close()
    summary = {}
    for k, per in out.items():
        g = [a for a in per if a in GOOGLE_AGENTS and per[a].get("verdict") == "live"]
        b = [a for a in per if a in BING_AGENTS and per[a].get("verdict") == "live"]
        gt = sorted({str(per[a].get("type")) for a in g})
        summary[k] = {"google_live": g, "bing_live": b, "google_types": gt,
                      "google_checked": [a for a in per if a in GOOGLE_AGENTS and per[a].get("verdict") != "no_answer"],
                      "bing_checked": [a for a in per if a in BING_AGENTS and per[a].get("verdict") != "no_answer"]}
    return {"build": GOLDCHECK_BUILD, "seed": seed, "agents": list(agents), "modes": list(modes), "keys": len(keys),
            "seconds": round(time.time() - t0, 1), "requests": f.stats, "summary": summary, "detail": out}
