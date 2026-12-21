#!/usr/bin/env bash
# Из чего сложилась цена прогонов Andrew (кабинет: пользователь 14 — приложение, 0 — ключ владельца): стоимость по операциям кабинета (run_ops.cost) и по платным шагам ответа
# фильтров (L2.5, L3, geo_exist — модель, пакеты, токены, $), кластеры. Прогоны с 14.12 + более ранние прогоны с тем же
# сидом (группы G1, G2… — для сравнения). Числа открыто; сиды — только зашифрованными. Регрессионные прогоны (rs/rp/rl/t…,
# пробы) не берутся. Только чтение.
set -uo pipefail
W=$(mktemp -d /tmp/rcb-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/ws_pub.pem" <<'PEM_EOF'
-----BEGIN PUBLIC KEY-----
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAzQzX3zZdkX9HDiVbzW5p
u4Jwwrqx+olFeQ4XcAZGNSqVqM9JOc6bS0zR0Vsai/Wa9dyDPKk5oMqq4/MwJPN7
3pejRaeYWp0D1uta0lGfppKPB3cF0NUZidTyFsY+br5+6izyHKU1eB86kpYRDEUw
ltHoxBEgtsLyC+RkndrivknZFf0NI77/NT99ROkuYr/LWtWVVel4AaLg1FaPEgAe
ubDiyGnvI3O3utfzbRY8S0VNz7+WwJ0Q1ZE4lk0MxGJdX/eKvS0rnjOFF0bnPoxD
I+bAhLTj3s/wzTfnSDjjsFlZEBtGx/A5iJIqqxDEQWdO/TamCX+PXMb5EE66UYKD
skZgazfQe7iG01vnx49H89z0X5403sel7Hfmw3EDPiqygr5kWLY7X4dt4EkVPDDk
/wJssKBgrnUwwIn6Cpzu+DGctzXENDDS605Y1p7gAnaRmHxFccplMFk1jhDc9+R7
S3rv62rhge0/RcJewVtxs6zNWcD5O8Sjc5ygge+Adek/AgMBAAE=
-----END PUBLIC KEY-----
PEM_EOF
cat > "$W/p.py" <<'PY_EOF'
import gzip, json, os, re, sqlite3, subprocess, sys, tempfile
PUB = sys.argv[1]
RUNS = "/var/data/runs/0"
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
db.row_factory = sqlite3.Row
rcols = [r[1] for r in db.execute("PRAGMA table_info(runs)")]
ocols = [r[1] for r in db.execute("PRAGMA table_info(run_ops)")]
print("runs:", rcols)
print("run_ops:", ocols)
SKIP = re.compile(r"^(r[spl]\d+|t\d+|probe|night)", re.I)

def seed_of(row):
    d = dict(row)
    for k in ("seed", "query", "topic"):
        if d.get(k):
            return str(d[k])
    for k, v in d.items():
        if isinstance(v, str) and v.startswith("{") and '"seed"' in v:
            try:
                return str(json.loads(v).get("seed") or "")
            except Exception:  # noqa: BLE001
                pass
    return ""

def cc_of(row):
    d = dict(row)
    for k in ("region", "country", "cc"):
        if d.get(k):
            return str(d[k])
    return "?"

# rows = [r for r in db.execute("SELECT * FROM runs WHERE user_id = 0 ORDER BY created_at") if not SKIP.match(str(r["id"]))]
# 21.12: created_at — секунды эпохи; прогоны Andrew в приложении — пользователь 14 (его выгрузка 19:49 UTC совпала с прогоном 14)
USERS = (14, 0)
# rows = [r for r in db.execute("SELECT * FROM runs WHERE user_id IN (14, 0) ORDER BY created_at") if not SKIP.match(str(r["id"]))]
# 21.12 (2): у пользователя 0 тысячи повторов с теми же сидами (задания повторов взяты из кабинета) — только 14
rows = [r for r in db.execute("SELECT * FROM runs WHERE user_id = 14 ORDER BY created_at") if not SKIP.match(str(r["id"]))]
norm = lambda s: re.sub(r"\s+", " ", s.lower().replace("ё", "е")).strip()
# recent = [r for r in rows if str(r["created_at"]) >= "2026-12-14"]
recent = [r for r in rows if float(r["created_at"] or 0) >= 1797206400]   # с 14.12 00:00 UTC
seeds = {norm(seed_of(r)) for r in recent if seed_of(r)}
recent_ids = {str(r['id']) for r in recent}
pick = [r for r in rows if str(r['id']) in recent_ids or norm(seed_of(r)) in seeds]
groups = {}
for r in pick:
    groups.setdefault(norm(seed_of(r)), "G%d" % (len(groups) + 1))

def load(rid, f):
    p = os.path.join(RUNS, rid, f or "")
    if not f or not os.path.exists(p):
        return None
    try:
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:  # noqa: BLE001
        try:
            return json.load(open(p, encoding="utf-8"))
        except Exception:  # noqa: BLE001
            return None

def stage(st, keys):
    if not isinstance(st, dict):
        return "-"
    out = []
    for k in keys:
        v = st.get(k)
        if v is None:
            continue
        out.append(f"{k}={round(v, 4) if isinstance(v, float) else v}")
    return " ".join(out) or "-"

enc_map = {}
print(f"прогонов владельца с 14.12: {len(recent)}; с теми же сидами раньше: {len(pick) - len(recent)}; групп сидов: {len(groups)}")
for r in sorted(pick, key=lambda r: (groups[norm(seed_of(r))], str(r["created_at"]))):
    rid = str(r["id"]); g = groups[norm(seed_of(r))]
    enc_map[rid] = seed_of(r)
    ops = db.execute("SELECT * FROM run_ops WHERE run_id = ? ORDER BY id", (rid,)).fetchall()
    tot = 0.0; opl = []
    for o in ops:
        c = float(o["cost"] or 0) if "cost" in o.keys() else 0.0
        ch = float(o["charged"] or 0) if "charged" in o.keys() else 0.0
        tot += c; opl.append(f"{o['op']}={c:.4f}/{ch:.4f}")
    import datetime as _dt
    _t = _dt.datetime.utcfromtimestamp(float(r['created_at'] or 0)).strftime('%d.%m %H:%M')
    print(f"\n{g} | {rid} | user {r['user_id']} | {_t} UTC | {cc_of(r)} | {r['mode']} | runs.cost ${float(r['cost'] or 0):.4f} "
          f"charged ${float(r['charged'] or 0):.4f} | run_ops: {' '.join(opl)}")
    fo = [o for o in ops if o["op"] == "filters"]
    d = load(rid, fo[-1]["file"]) if fo and "file" in fo[-1].keys() else None
    if isinstance(d, dict):
        nv = len(d.get("keywords") or []); ng = len(d.get("keywords_grey") or [])
        nt = len(((d.get("_trace") or {}).get("blocked_keywords")) or {})
        src = d.get("keywords_sources") or {}
        nsrc = {}
        if isinstance(src, dict):
            for v in src.values():
                k = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)[:20]
                nsrc[k] = nsrc.get(k, 0) + 1
        print(f"   ключи: VALID {nv}, GREY {ng}, срезано {nt}; источники {nsrc}")
        for key in ("l2_5_stats", "l25_stats", "l2_5_filter_stats"):
            if isinstance(d.get(key), dict):
                print("   L2.5:", stage(d[key], ("model", "thinking_level", "input", "batches", "prompt_tokens", "output_tokens",
                                                "thinking_tokens", "cost_usd", "wall_time_sec")))
                break
        print("   L3:  ", stage(d.get("l3_stats"), ("model", "reasoning_effort", "total", "input", "l3_trash", "l3_valid",
                                                    "l3_error", "batches", "batch_size", "tokens_prompt", "tokens_completion",
                                                    "tokens_thinking", "cost_usd", "wall_time")))
        ge = d.get("geo_exist_stats")
        print("   geo_exist:", stage(ge, ("llm_calls", "calls", "cost_usd", "wall")))
        pl = d.get("planner")
        if isinstance(pl, dict):
            print("   планировщик:", stage(pl, ("added", "ideas", "ideas_count", "metrics_count")),
                  json.dumps(pl.get("by_source"), ensure_ascii=False)[:160] if pl.get("by_source") else "")
    for o in ops:
        if o["op"] != "filters" and float(o["cost"] or 0) > 0 and "file" in o.keys():
            dd = load(rid, o["file"])
            if isinstance(dd, dict):
                m = dd.get("metrics") if isinstance(dd.get("metrics"), dict) else (dd.get("stats") or {})
                print(f"   {o['op']}:", stage(m, ("model", "n_keywords", "chunks", "tokens_in", "tokens_out", "cost_usd",
                                               "total_cost", "merge_cost_usd")))
payload = gzip.compress(json.dumps({"A": "run-cost", "seeds": enc_map}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(b):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)
with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt"); open(kf, "w").write(os.urandom(32).hex())
    open(os.path.join(td, "p.gz"), "wb").write(payload)
    subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", PUB, "-pkeyopt", "rsa_padding_mode:oaep",
                    "-pkeyopt", "rsa_oaep_md:sha256", "-in", kf, "-out", os.path.join(td, "k.enc")], check=True)
    subprocess.run(["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-iter", "200000", "-md", "sha256", "-salt", "-pass",
                    "file:" + kf, "-in", os.path.join(td, "p.gz"), "-out", os.path.join(td, "p.enc")], check=True)
    k64 = _enc2(open(os.path.join(td, "k.enc"), "rb").read()); p64 = _enc2(open(os.path.join(td, "p.enc"), "rb").read())
print("ENC-KEY2 " + k64)
for i in range(0, len(p64), 3000):
    print("ENC-DATA2 " + p64[i:i + 3000])
print("ENC-END")
PY_EOF
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p MemoryMax=2G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W/ws_pub.pem" 2>&1 | tail -700
