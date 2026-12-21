#!/usr/bin/env bash
# Цена одного и того же сида во времени: все прогоны кабинета (пользователи 0 и 14, в том числе повторы rs/rp/rl) с тем же
# сидом и регионом, что у прогона RID. По каждому: стоимость (cost) и списание (charged), из ответа фильтров — сколько
# ключей на входе, из них от планировщика, вход/пакеты/токены/$ у L2.5 и L3. Сид не печатается. Только чтение.
set -uo pipefail
RID="r_bbce78303a88882b6e"
sudo -u fgs /opt/fgs/venv/bin/python - "$RID" <<'PY'
import datetime, gzip, json, os, re, sqlite3, sys
RID = sys.argv[1]; RUNS = "/var/data/runs/0"
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
base = db.execute("SELECT * FROM runs WHERE id = ?", (RID,)).fetchone()
norm = lambda s: re.sub(r"\s+", " ", (s or "").lower().replace("ё", "е")).strip()
seed, reg = norm(base["seed"]), (base["region"] or "")
same = [r for r in db.execute("SELECT * FROM runs WHERE user_id IN (0, 14) ORDER BY created_at")
        if norm(r["seed"]) == seed]
print(f"прогонов с тем же сидом: {len(same)} (регион базового: {reg or '?'})")
def load(rid, f):
    p = os.path.join(RUNS, rid, f or "")
    if not f or not os.path.exists(p):
        return None
    try:
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:  # noqa: BLE001
        return None
def g(st, *ks):
    return {k: st.get(k) for k in ks if isinstance(st, dict) and st.get(k) is not None}
# for r in same[-45:]:
# 21.12 (2): только настоящие прогоны (id «r_…»), все; повторы rs/rp/rl — без них
real = [r for r in same if str(r['id']).startswith('r_')]
print(f"из них настоящих (r_…): {len(real)}")
for r in real:
    t = datetime.datetime.fromtimestamp(float(r["created_at"] or 0), datetime.timezone.utc).strftime("%d.%m %H:%M")
    tag = r["id"] if r["id"].startswith("r_") else r["id"].split("-")[0] + "-…"
    ops = db.execute("SELECT op, cost, charged, file FROM run_ops WHERE run_id = ? ORDER BY id", (r["id"],)).fetchall()
    opl = " ".join(f"{o['op']}={float(o['cost'] or 0):.4f}" for o in ops)
    print(f"\n{t} | {tag} | user {r['user_id']} | {r['region']} | cost ${float(r['cost'] or 0):.4f} charged ${float(r['charged'] or 0):.4f} | {opl}")
    fo = [o for o in ops if o["op"] == "filters"]
    d = load(r["id"], fo[-1]["file"]) if fo else None
    if not isinstance(d, dict):
        continue
    src = d.get("keywords_sources") or {}
    nin = (d.get("_trace") or {}).get("input_count")
    npl = sum(1 for v in src.values() if isinstance(v, list) and v == ["planner"]) if isinstance(src, dict) else None
    l3 = d.get("l3_stats") or {}
    l3in = l3.get("input_grey") or l3.get("input")
    l3src = None
    tr = d.get("_l3_trace") or []
    if isinstance(tr, list) and isinstance(src, dict) and src:
        l3src = sum(1 for x in tr if isinstance(x, dict) and src.get(x.get("keyword")) == ["planner"])
    print(f"   вход {nin}, из них только от планировщика {npl}; VALID {len(d.get('keywords') or [])}, GREY {len(d.get('keywords_grey') or [])}")
    print("   L2.5:", g(d.get("l2_5_stats") or {}, "model", "thinking_level", "input", "batches", "prompt_tokens", "output_tokens", "thinking_tokens", "cost_usd"))
    print("   L3:  ", g(l3, "model", "reasoning_effort", "effort_sent", "batches", "tokens_prompt", "tokens_completion", "tokens_thinking", "cost_usd", "l3_error"),
          f"| вход {l3in}, от планировщика {l3src}")
    print("   geo_exist:", g(d.get("geo_exist_stats") or {}, "skipped", "cost_usd", "llm_calls"))
    print("   страна:", (d.get('l3_stats') or {}).get('region') or (d.get('clusters') or {}).get('region'), "| кластеры:", g((d.get('clusters') or {}).get('metrics') or {}, 'cost_usd'))
PY
