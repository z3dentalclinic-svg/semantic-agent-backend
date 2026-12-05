"""
suffix_analysis_en.py — связки и покрытие по одному прогону EN-суффикса.

Ночное задание Andrew (05.12.2026), шаги 2–5. Читает только файлы прогона (trace.jsonl.gz),
к Google не обращается, сам прогон не меняет.

  Шаг 2. Сколько ключей вышло всего и сколько осталось после дедупликации.
         «Уникальный ключ» = ключ после дедупликации: один и тот же текст от трёх агентов — это один ключ.
  Шаг 3. По каждому агенту: какие структуры и какие именно буквы / цифры в них приносят ключи.
         Связка = агент + структура карты + конкретное значение перебора (буква, цифра, слово).
  Шаг 4. Какие связки и в каких агентах нужны, чтобы покрыть 90 / 80 / 70 % ключей прогона,
         если брать агентов по очереди (внутри агента — его собственный минимальный набор).
  Шаг 5. То же покрытие, если выбирать связки сразу по всем агентам: тот же ключ берётся там,
         где он стоит меньше запросов. Это «оптимизированная карта» прогона.

Цена = число запросов к Google. Мусорные ключи не убираются (решение Andrew: мусор снимают фильтры).

Запрос карты не зависит от сида: (агент, тип, структура, позиция курсора, лейбл запроса).
По этому ключу карты разных сидов складываются. Лейбл, а не suffix_val: у TRG и M_SEP буква
перебора записана только в лейбле (trg_22_lo_s, sep_plain_s), suffix_val у них один на всю структуру.
Для чтения из лейбла вырезается общая для структуры часть — остаётся само значение (буква, цифра).
"""

import gzip
import heapq
import json
import math
import os
import time
from typing import Dict, List, Optional, Tuple

ANALYSIS_BUILD = "suffix_analysis_en_0.1"
ANALYSIS_FILE = "analysis.json.gz"
THRESHOLDS = (90, 80, 70)
OK_STATUSES = ("ok", "empty")
AGENT_STRUCT_ROWS = 400          # строк структур на агента в файле (отсортированы по вкладу)
SUMMARY_TOP_STRUCTS = 12         # строк в короткой сводке


def _norm(kw) -> str:
    return " ".join(str(kw).lower().split())


def _req_id(t: dict) -> Tuple[str, str, str, str, str]:
    return (str(t.get("agent") or ""), str(t.get("suffix_type") or ""), str(t.get("structure") or ""),
            str(t.get("cp_tag") or ""), str(t.get("suffix_label") or ""))


_LABEL_SEPARATORS = "_|:@"


def _common_prefix(labels) -> str:
    """Общее начало лейблов структуры, обрезанное по границе слова (после _ | : @)."""
    labels = list(labels)
    if len(labels) < 2:
        return ""
    pref = os.path.commonprefix(labels)
    cut = max(pref.rfind(ch) for ch in _LABEL_SEPARATORS)
    return pref[:cut + 1] if cut >= 0 else ""


def _greedy(req_keys: List[frozenset], candidates: List[int], goal: int) -> Tuple[List[int], List[int]]:
    """
    Жадное покрытие: каждый раз берётся запрос, который добавляет больше всего ещё не покрытых ключей.
    → (выбранные запросы по порядку, сколько ключей покрыто после каждого). При равенстве — меньший номер.
    """
    covered: set = set()
    heap = [(-len(req_keys[i]), i) for i in candidates if req_keys[i]]
    heapq.heapify(heap)
    chosen: List[int] = []
    cum: List[int] = []
    while heap and len(covered) < goal:
        neg, i = heapq.heappop(heap)
        gain = len(req_keys[i] - covered)
        if gain == 0:
            continue
        if heap and gain < -heap[0][0]:
            heapq.heappush(heap, (-gain, i))
            continue
        covered |= req_keys[i]
        chosen.append(i)
        cum.append(len(covered))
    return chosen, cum


def _prefix_for(cum: List[int], need: int) -> int:
    """Сколько первых запросов жадного порядка нужно, чтобы покрыть need ключей (−1 — не достигается)."""
    for n, c in enumerate(cum, 1):
        if c >= need:
            return n
    return -1


def _prune(req_keys: List[frozenset], chosen: List[int], need: int) -> List[int]:
    """Убирает из набора запросы, без которых покрытие остаётся не ниже need (с конца жадного порядка)."""
    count: Dict[int, int] = {}
    for i in chosen:
        for k in req_keys[i]:
            count[k] = count.get(k, 0) + 1
    covered = len(count)
    keep = set(chosen)
    for i in reversed(chosen):
        lose = sum(1 for k in req_keys[i] if count[k] == 1)
        if covered - lose >= need:
            keep.discard(i)
            covered -= lose
            for k in req_keys[i]:
                count[k] -= 1
                if count[k] == 0:
                    del count[k]
    return [i for i in chosen if i in keep]


def _group_map(ids: List[tuple], idxs: List[int], show=None) -> dict:
    """Набор запросов → агент → структуры → значения перебора (show: лейбл → значение для чтения)."""
    by_agent: Dict[str, Dict[tuple, List[str]]] = {}
    for i in idxs:
        agent, stype, structure, cp, label = ids[i]
        by_agent.setdefault(agent, {}).setdefault((stype, structure, cp), []).append(
            show(ids[i]) if show else label)
    out = {}
    for agent, structs in by_agent.items():
        rows = [{"type": k[0], "structure": k[1], "cp": k[2], "values": sorted(v), "requests": len(v)}
                for k, v in structs.items()]
        rows.sort(key=lambda r: (-r["requests"], r["type"], r["structure"], r["cp"]))
        out[agent] = {"requests": sum(r["requests"] for r in rows), "structures": len(rows), "rows": rows}
    return out


def analyze_trace_rows(rows, run_id: str = "", seed: str = "") -> dict:
    """rows — итератор строк трейса (dict). → полный результат анализа."""
    t0 = time.time()
    key_index: Dict[str, int] = {}
    key_text: List[str] = []
    ids: List[tuple] = []                   # номер запроса → ключ запроса карты
    req_keys: List[frozenset] = []          # номер запроса → ключи (номера)
    id_seen: Dict[tuple, int] = {}
    collisions = 0
    status_counts: Dict[str, int] = {}
    agent_sent: Dict[str, int] = {}
    agent_ok: Dict[str, int] = {}
    raw_suggestions = 0
    # структура агента → сколько значений отправлено / список запросов
    struct_sent: Dict[tuple, int] = {}
    struct_reqs: Dict[tuple, List[int]] = {}
    struct_labels: Dict[tuple, set] = {}    # (тип, структура, cp) → все лейблы структуры, у всех агентов
    label_val: Dict[tuple, str] = {}        # (тип, структура, cp, лейбл) → suffix_val
    raw_texts: set = set()                  # ключи как пришли, без приведения регистра

    for t in rows:
        st = t.get("status") or ""
        status_counts[st] = status_counts.get(st, 0) + 1
        rid = _req_id(t)
        agent = rid[0]
        agent_sent[agent] = agent_sent.get(agent, 0) + 1
        skey = rid[:4]
        struct_sent[skey] = struct_sent.get(skey, 0) + 1
        struct_labels.setdefault(rid[1:4], set()).add(rid[4])
        label_val[rid[1:]] = str(t.get("suffix_val") if t.get("suffix_val") is not None else "")
        res = t.get("results") or []
        if st != "ok" or not res:
            continue
        agent_ok[agent] = agent_ok.get(agent, 0) + 1
        ks = set()
        for kw in res:
            k = _norm(kw)
            if not k:
                continue
            raw_texts.add(kw)
            j = key_index.get(k)
            if j is None:
                j = len(key_text)
                key_index[k] = j
                key_text.append(k)
            ks.add(j)
        raw_suggestions += len(res)
        if rid in id_seen:                  # два запроса с одним ключом карты — складываются
            collisions += 1
            i = id_seen[rid]
            req_keys[i] = frozenset(req_keys[i] | ks)
            continue
        i = len(ids)
        id_seen[rid] = i
        ids.append(rid)
        req_keys.append(frozenset(ks))
        struct_reqs.setdefault(skey, []).append(i)

    n_keys = len(key_text)
    n_req_sent = sum(status_counts.values())
    n_prod = len(ids)

    # значение перебора для чтения: лейбл без общей для структуры части
    prefixes = {k: _common_prefix(v) for k, v in struct_labels.items()}

    def show(rid: tuple) -> str:
        label = rid[4]
        pref = prefixes.get(rid[1:4]) or ""
        rest = label[len(pref):] if pref and label.startswith(pref) else ""
        return rest or label_val.get(rid[1:]) or label

    # ── Шаг 2: ключи по агентам, сумма до дедупликации и после ──
    agent_keys: Dict[str, set] = {}
    for i, rid in enumerate(ids):
        agent_keys.setdefault(rid[0], set()).update(req_keys[i])
    agents = sorted(agent_keys, key=lambda a: (-len(agent_keys[a]), a))
    raw_sum = sum(len(v) for v in agent_keys.values())
    key_agents = [0] * n_keys
    for a in agents:
        for k in agent_keys[a]:
            key_agents[k] += 1
    only_one_agent = sum(1 for c in key_agents if c == 1)
    step2 = {
        "suggestions_received": raw_suggestions,          # все подсказки во всех ответах
        "keys_sum_over_agents": raw_sum,                  # сумма ключей по агентам (ключ у трёх агентов = 3)
        "keys_deduplicated": n_keys,                      # после дедупликации (без учёта регистра и лишних пробелов)
        "keys_exact_text": len(raw_texts),                # разных текстов как вернул Google (счёт парсера)
        "duplicates_removed": raw_sum - n_keys,
        "keys_from_one_agent_only": only_one_agent,
        "by_agent": {a: len(agent_keys[a]) for a in agents},
    }

    # ── Шаг 3: по каждому агенту — структуры и значения, которые приносят ключи ──
    by_agent_idx: Dict[str, List[int]] = {}
    for i, rid in enumerate(ids):
        by_agent_idx.setdefault(rid[0], []).append(i)
    agent_min: Dict[str, List[int]] = {}
    step3 = {}
    for a in agents:
        chosen, _cum = _greedy(req_keys, by_agent_idx[a], len(agent_keys[a]))
        agent_min[a] = chosen
        in_min = set(chosen)
        rows_a = []
        for skey, lst in struct_reqs.items():
            if skey[0] != a:
                continue
            keys_s = set()
            for i in lst:
                keys_s |= req_keys[i]
            min_vals = sorted(show(ids[i]) for i in lst if i in in_min)
            rows_a.append({
                "type": skey[1], "structure": skey[2], "cp": skey[3],
                "sent": struct_sent.get(skey, 0),                 # значений перебора отправлено
                "productive": len(lst),                           # из них принесли хотя бы один ключ
                "productive_values": sorted(show(ids[i]) for i in lst),
                "keys": len(keys_s),
                "needed": len(min_vals),                          # входят в минимальный набор агента
                "needed_values": min_vals,
            })
        rows_a.sort(key=lambda r: (-r["needed"], -r["keys"], r["type"], r["structure"], r["cp"]))
        step3[a] = {
            "requests_sent": agent_sent.get(a, 0),
            "requests_with_keys": len(by_agent_idx[a]),
            "keys": len(agent_keys[a]),
            "min_requests_for_all_agent_keys": len(chosen),
            "structures_sent": sum(1 for k in struct_sent if k[0] == a),
            "structures_with_keys": len(rows_a),
            "structures_needed": sum(1 for r in rows_a if r["needed"]),
            "rows_total": len(rows_a),
            "rows": rows_a[:AGENT_STRUCT_ROWS],
        }

    # ── порядок агентов по вкладу (каждый следующий добавляет больше всего новых ключей) ──
    order, covered = [], set()
    left = list(agents)
    while left:
        best = max(left, key=lambda a: (len(agent_keys[a] - covered), -agents.index(a)))
        order.append({"agent": best, "adds": len(agent_keys[best] - covered)})
        covered |= agent_keys[best]
        order[-1]["cum"] = len(covered)
        order[-1]["cum_pct"] = round(100.0 * len(covered) / max(n_keys, 1), 2)
        left.remove(best)

    needs = {T: int(math.ceil(n_keys * T / 100.0)) for T in THRESHOLDS}

    # ── Шаг 4: агенты по очереди, внутри агента — его минимальный набор ──
    step4 = {}
    for T in THRESHOLDS:
        need = needs[T]
        cov: set = set()
        picked: List[int] = []
        for o in order:
            if len(cov) >= need:
                break
            for i in agent_min[o["agent"]]:
                if len(cov) >= need:
                    break
                if req_keys[i] - cov:
                    cov |= req_keys[i]
                    picked.append(i)
        g = _group_map(ids, picked, show)
        step4[str(T)] = {"need_keys": need, "covered_keys": len(cov),
                         "coverage_pct": round(100.0 * len(cov) / max(n_keys, 1), 2),
                         "requests": len(picked),
                         "by_agent": {a: v["requests"] for a, v in g.items()},
                         "_idx": picked}

    # ── Шаг 5: выбор сразу по всем агентам + удаление лишнего ──
    all_chosen, all_cum = _greedy(req_keys, list(range(n_prod)), n_keys)
    step5 = {"100": {"requests": len(all_chosen), "covered_keys": all_cum[-1] if all_cum else 0,
                     "by_agent": {a: v["requests"] for a, v in _group_map(ids, all_chosen, show).items()}}}
    maps = {}
    for T in THRESHOLDS:
        need = needs[T]
        n = _prefix_for(all_cum, need)
        prefix = all_chosen[:n] if n > 0 else list(all_chosen)
        pruned = _prune(req_keys, prefix, need)
        cov = set()
        for i in pruned:
            cov |= req_keys[i]
        g = _group_map(ids, pruned, show)
        step5[str(T)] = {"need_keys": need, "covered_keys": len(cov),
                         "coverage_pct": round(100.0 * len(cov) / max(n_keys, 1), 2),
                         "requests": len(pruned), "requests_before_prune": len(prefix),
                         "saved_vs_step4": step4[str(T)]["requests"] - len(pruned),
                         "structures": sum(v["structures"] for v in g.values()),
                         "by_agent": {a: v["requests"] for a, v in g.items()}}
        maps[str(T)] = {"requests": [list(ids[i]) for i in pruned], "grouped": g}
    for T in THRESHOLDS:
        step4[str(T)].pop("_idx", None)

    return {
        "build": ANALYSIS_BUILD, "run_id": run_id, "seed": seed,
        "analysis_seconds": round(time.time() - t0, 1),
        "requests_sent": n_req_sent, "requests_with_keys": n_prod,
        "statuses": dict(sorted(status_counts.items())),
        "fail_pct": round(100.0 * sum(v for k, v in status_counts.items() if k not in OK_STATUSES)
                          / max(n_req_sent, 1), 2),
        "request_id_collisions": collisions,
        "step2": step2,
        "agent_order": order,
        "step3": step3,
        "step4": step4,
        "step5": step5,
        "maps": maps,
    }


def summarize(A: dict) -> dict:
    """Короткая сводка анализа (для статуса очереди и чтения без лишнего объёма)."""
    s3 = A.get("step3") or {}
    top = {}
    for T in THRESHOLDS:
        g = ((A.get("maps") or {}).get(str(T)) or {}).get("grouped") or {}
        rows = []
        for agent, v in g.items():
            for r in v["rows"]:
                rows.append([agent, r["type"], r["structure"], r["cp"], r["requests"]])
        rows.sort(key=lambda r: -r[4])
        top[str(T)] = rows[:SUMMARY_TOP_STRUCTS]
    return {
        "build": A.get("build"), "run_id": A.get("run_id"), "seed": A.get("seed"),
        "requests_sent": A.get("requests_sent"), "requests_with_keys": A.get("requests_with_keys"),
        "fail_pct": A.get("fail_pct"), "statuses": A.get("statuses"),
        "request_id_collisions": A.get("request_id_collisions"),
        "step2": A.get("step2"),
        "agent_order": A.get("agent_order"),
        "step3": {a: {k: v[k] for k in ("requests_sent", "requests_with_keys", "keys",
                                        "min_requests_for_all_agent_keys", "structures_sent",
                                        "structures_with_keys", "structures_needed")}
                  for a, v in s3.items()},
        "step4": A.get("step4"),
        "step5": A.get("step5"),
        "top_structures": top,
    }


def _iter_trace(path: str):
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                yield json.loads(line)


def analyze_run(run_dir: str, run_id: str = "", seed: str = "", force: bool = False) -> dict:
    """Анализ прогона по его папке. Результат пишется в analysis.json.gz; повторный вызов читает файл."""
    out = os.path.join(run_dir, ANALYSIS_FILE)
    if not force and os.path.exists(out):
        return load_analysis(run_dir)
    A = analyze_trace_rows(_iter_trace(os.path.join(run_dir, "trace.jsonl.gz")), run_id=run_id, seed=seed)
    tmp = out + ".tmp"
    with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=5) as f:
        json.dump(A, f, ensure_ascii=False)
    os.replace(tmp, out)
    return A


def load_analysis(run_dir: str) -> Optional[dict]:
    try:
        with gzip.open(os.path.join(run_dir, ANALYSIS_FILE), "rt", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


# ══════════════════════════════════════════════════════════════════════
# v0.2 — шаги 6 и 7: карта по всем сидам и проверка урезанной карты
#
#   Шаг 6. Карты сидов складываются: в общую карту порога входят все запросы, которые вошли
#          в карту этого порога хотя бы у одного сида («сложенная» карта). Затем из неё убирается
#          то, без чего порог всё ещё выполняется на КАЖДОМ сиде («оптимизированная» карта).
#   Шаг 7. Прогон урезанной карты сравнивается с полным прогоном того же сида.
# ══════════════════════════════════════════════════════════════════════
COMBINE_BUILD = "suffix_analysis_en_0.2"


def _run_keys_by_request(run_dir: str, wanted: Optional[set] = None):
    """Трейс прогона → ({ключ запроса карты: множество номеров ключей}, всего ключей, отправленные запросы).
    wanted — если задан, множества ключей хранятся только для этих запросов (экономия памяти)."""
    key_index: Dict[str, int] = {}
    by_req: Dict[tuple, set] = {}
    sent: set = set()
    for t in _iter_trace(os.path.join(run_dir, "trace.jsonl.gz")):
        rid = _req_id(t)
        sent.add(rid)
        res = t.get("results") or []
        if t.get("status") != "ok" or not res:
            continue
        keep = wanted is None or rid in wanted
        for kw in res:
            k = _norm(kw)
            if not k:
                continue
            j = key_index.get(k)
            if j is None:
                j = len(key_index)
                key_index[k] = j
            if keep:
                by_req.setdefault(rid, set()).add(j)
    return by_req, len(key_index), sent


def _joint_select(cands: List[tuple], seed_req: List[Dict[tuple, set]], needs: List[int]) -> List[tuple]:
    """Из запросов-кандидатов выбирает набор, который держит порог на каждом сиде, и убирает лишнее."""
    n = len(seed_req)
    covered = [set() for _ in range(n)]
    empty: set = set()

    def gain(rid) -> int:
        g = 0
        for s in range(n):
            if len(covered[s]) < needs[s]:
                g += len(seed_req[s].get(rid, empty) - covered[s])
        return g

    heap = [(-sum(len(seed_req[s].get(rid, empty)) for s in range(n)), i) for i, rid in enumerate(cands)]
    heapq.heapify(heap)
    chosen: List[int] = []
    while heap and any(len(covered[s]) < needs[s] for s in range(n)):
        neg, i = heapq.heappop(heap)
        g = gain(cands[i])
        if g == 0:
            continue
        if heap and g < -heap[0][0]:
            heapq.heappush(heap, (-g, i))
            continue
        for s in range(n):
            covered[s] |= seed_req[s].get(cands[i], empty)
        chosen.append(i)
    # удаление лишнего: с конца, пока порог держится на каждом сиде
    counts = [dict() for _ in range(n)]
    for i in chosen:
        for s in range(n):
            for k in seed_req[s].get(cands[i], empty):
                counts[s][k] = counts[s].get(k, 0) + 1
    cov = [len(c) for c in counts]
    keep = set(chosen)
    for i in reversed(chosen):
        lose = [sum(1 for k in seed_req[s].get(cands[i], empty) if counts[s][k] == 1) for s in range(n)]
        if all(cov[s] - lose[s] >= min(needs[s], cov[s]) for s in range(n)):
            keep.discard(i)
            for s in range(n):
                cov[s] -= lose[s]
                for k in seed_req[s].get(cands[i], empty):
                    counts[s][k] -= 1
                    if counts[s][k] == 0:
                        del counts[s][k]
    return [cands[i] for i in chosen if i in keep]


def _map_view(req_ids: List[tuple], prefixes: Optional[dict] = None) -> dict:
    """Запросы карты → агент → структуры → лейблы."""
    by_agent: Dict[str, Dict[tuple, List[str]]] = {}
    for agent, stype, structure, cp, label in req_ids:
        by_agent.setdefault(agent, {}).setdefault((stype, structure, cp), []).append(label)
    out = {}
    for agent, structs in by_agent.items():
        rows = [{"type": k[0], "structure": k[1], "cp": k[2], "labels": sorted(v), "requests": len(v)}
                for k, v in structs.items()]
        rows.sort(key=lambda r: (-r["requests"], r["type"], r["structure"], r["cp"]))
        out[agent] = {"requests": sum(r["requests"] for r in rows), "structures": len(rows), "rows": rows}
    return out


def combine_runs(runs: List[dict], out_path: Optional[str] = None) -> dict:
    """
    runs: [{"seed", "run_id", "run_dir"}] — полные прогоны сидов (у каждого есть анализ).
    → общая карта по порогам: сложенная (union) и оптимизированная (joint), покрытие на каждом сиде.
    """
    t0 = time.time()
    per_seed_maps = []
    for r in runs:
        A = analyze_run(r["run_dir"], r.get("run_id", ""), r.get("seed", ""))
        per_seed_maps.append({str(T): [tuple(x) for x in A["maps"][str(T)]["requests"]] for T in THRESHOLDS})
    union = {str(T): sorted(set().union(*[set(m[str(T)]) for m in per_seed_maps])) for T in THRESHOLDS}
    wanted = set().union(*[set(v) for v in union.values()]) if union else set()

    seed_req, n_keys, seed_sent = [], [], []
    for r in runs:
        by_req, nk, sent = _run_keys_by_request(r["run_dir"], wanted)
        seed_req.append(by_req)
        n_keys.append(nk)
        seed_sent.append(sent)

    def evaluate(req_ids: List[tuple]) -> dict:
        ids = set(req_ids)
        rows = {}
        for s, r in enumerate(runs):
            cov = set()
            for rid in ids:
                ks = seed_req[s].get(rid)
                if ks:
                    cov |= ks
            rows[r["seed"]] = {"keys": n_keys[s], "covered": len(cov),
                               "coverage_pct": round(100.0 * len(cov) / max(n_keys[s], 1), 2),
                               "requests_in_seed_map": sum(1 for rid in ids if rid in seed_sent[s])}
        return rows

    out = {"build": COMBINE_BUILD, "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "runs": [{"seed": r["seed"], "run_id": r.get("run_id")} for r in runs],
           "thresholds": {}, "maps": {"union": {}, "joint": {}}}
    for T in THRESHOLDS:
        key = str(T)
        needs = [int(math.ceil(n * T / 100.0)) for n in n_keys]
        joint = _joint_select(union[key], seed_req, needs)
        ev_u, ev_j = evaluate(union[key]), evaluate(joint)
        vu, vj = _map_view(union[key]), _map_view(joint)
        out["thresholds"][key] = {
            "per_seed_own_map_requests": {r["seed"]: len(per_seed_maps[s][key]) for s, r in enumerate(runs)},
            "union": {"requests": len(union[key]), "by_agent": {a: v["requests"] for a, v in vu.items()},
                      "min_coverage_pct": min((v["coverage_pct"] for v in ev_u.values()), default=None),
                      "per_seed": ev_u},
            "joint": {"requests": len(joint), "by_agent": {a: v["requests"] for a, v in vj.items()},
                      "structures": sum(v["structures"] for v in vj.values()),
                      "min_coverage_pct": min((v["coverage_pct"] for v in ev_j.values()), default=None),
                      "per_seed": ev_j},
        }
        out["maps"]["union"][key] = [list(x) for x in union[key]]
        out["maps"]["joint"][key] = [list(x) for x in joint]
        out.setdefault("views", {})[key] = vj
    out["combine_seconds"] = round(time.time() - t0, 1)
    if out_path:
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        tmp = out_path + ".tmp"
        with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=5) as f:
            json.dump(out, f, ensure_ascii=False)
        os.replace(tmp, out_path)
    return out


def combine_summary(C: dict) -> dict:
    """Короткая сводка общей карты."""
    th = {}
    for T, v in (C.get("thresholds") or {}).items():
        top = []
        for agent, av in ((C.get("views") or {}).get(T) or {}).items():
            for r in av["rows"]:
                top.append([agent, r["type"], r["structure"], r["cp"], r["requests"]])
        top.sort(key=lambda r: -r[4])
        th[T] = {
            "union": {k: v["union"][k] for k in ("requests", "by_agent", "min_coverage_pct")},
            "joint": {k: v["joint"][k] for k in ("requests", "by_agent", "structures", "min_coverage_pct")},
            "joint_per_seed": {s: [x["coverage_pct"], x["requests_in_seed_map"]] for s, x in v["joint"]["per_seed"].items()},
            "own_map_requests": v["per_seed_own_map_requests"],
            "top_structures": top[:SUMMARY_TOP_STRUCTS],
        }
    return {"build": C.get("build"), "created_at": C.get("created_at"), "runs": C.get("runs"),
            "combine_seconds": C.get("combine_seconds"), "thresholds": th}


def load_map(path: str) -> Optional[dict]:
    try:
        with gzip.open(path, "rt", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def compare_runs(full_dir: str, reduced_dir: str, threshold: Optional[int] = None) -> dict:
    """Шаг 7: что дал прогон урезанной карты относительно полного прогона того же сида."""
    full_keys: set = set()
    red_keys: set = set()
    n_req = n_ok = 0
    for t in _iter_trace(os.path.join(full_dir, "trace.jsonl.gz")):
        if t.get("status") == "ok":
            for kw in t.get("results") or []:
                k = _norm(kw)
                if k:
                    full_keys.add(k)
    statuses: Dict[str, int] = {}
    for t in _iter_trace(os.path.join(reduced_dir, "trace.jsonl.gz")):
        n_req += 1
        st = t.get("status") or ""
        statuses[st] = statuses.get(st, 0) + 1
        if st == "ok":
            n_ok += 1
            for kw in t.get("results") or []:
                k = _norm(kw)
                if k:
                    red_keys.add(k)
    common = len(full_keys & red_keys)
    pct = round(100.0 * common / max(len(full_keys), 1), 2)
    out = {"requests": n_req, "requests_ok": n_ok, "statuses": dict(sorted(statuses.items())),
           "keys_full_run": len(full_keys), "keys_reduced_run": len(red_keys),
           "keys_in_both": common, "coverage_of_full_pct": pct,
           "keys_new_vs_full": len(red_keys - full_keys)}
    if threshold is not None:
        out["threshold"] = threshold
        out["reached"] = pct >= threshold
    return out
