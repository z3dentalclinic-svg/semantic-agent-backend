#!/usr/bin/env bash
# Проверка Q1 (22.12) после выкладки. A) прогон Andrew «школа английского» (KZ): его ключи через выложенную цепочку
# без L3 (pre,geo,bpf,rel,l0,l15v2,l2,l25) — что срезала проверка уточнения. B) все VALID-ключи «без уточнения сида»
# из прогонов rl3 (193 задания) — через ту же проверку (промпт берётся из выложенного main.py): сколько срезано по
# сидам. Открыто — числа; сиды и ключи — зашифрованы. Платно: Flash-Lite, около 5 центов.
set -uo pipefail
W=$(mktemp -d /tmp/q1v-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import ast, collections, gzip, json, logging, os, sqlite3, subprocess, sys, tempfile, time, urllib.request
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
PUB = sys.argv[1]
GK = os.environ.get("GEMINI_API_KEY", "")
src = open("/opt/fgs/app/main.py", encoding="utf-8").read()
ns = {}
for node in ast.parse(src).body:
    if isinstance(node, ast.Assign) and any(getattr(t, "id", "") in ("QUAL_PROMPT", "QUAL_REASON") for t in node.targets):
        exec(compile(ast.Module([node], []), "main.py", "exec"), ns)
    # q1_0.2: сама функция и помощники — из выложенного main.py
    if isinstance(node, ast.FunctionDef) and node.name in ("_qual_is_place", "_qual_seed_forms", "_qual_is_dependent",
                                                           "_qualifier_check_pass"):
        exec(compile(ast.Module([node], []), "main.py", "exec"), ns)
assert "QUAL_PROMPT" in ns, "в выложенном main.py нет QUAL_PROMPT"
from filters.l2_5_filter import apply_l2_5_filter, L2_5Config
from geo import districts as GD
from geo import geobase as GB
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
norm = lambda s: " ".join((s or "").lower().replace("ё", "е").split())
def load(uid, rid, op="filters"):
    o = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = ? ORDER BY id DESC", (rid, op)).fetchone()
    with gzip.open(os.path.join("/var/data/runs", str(uid), rid, o["file"]), "rt", encoding="utf-8") as fh:
        return json.load(fh)
secret = {}
# A
RID = "r_b1a04c0a6375221d2e"
parse = load(14, RID, "parse"); old = load(14, RID)
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
body = json.dumps({"keywords": parse.get("keywords") or [], "seed": parse.get("seed"), "country": "kz", "language": "ru",
                   "filters": "pre,geo,bpf,rel,l0,l15v2,l2,l25", "planner": False}, ensure_ascii=False).encode()
req = urllib.request.Request("http://127.0.0.1:8000/api/apply-filters", data=body, method="POST",
                             headers={"Authorization": "Bearer " + KEY, "Content-Type": "application/json",
                                      "X-Run": "probe-q1", "User-Agent": "fgs-probe"})
t0 = time.time()
d = json.loads(urllib.request.urlopen(req, timeout=900).read().decode())
q = (d.get("l2_5_stats") or {}).get("qualifier") or {}
bl = (d.get("_trace") or {}).get("blocked_keywords") or {}
qcut = sorted(k for k, v in bl.items() if "проверка уточнения" in str((v or {}).get("reason", "")))
oldv = {norm(k if isinstance(k, str) else k.get("keyword", "")) for k in old.get("keywords") or []}
print(f"A) прогон KZ без L3: {time.time() - t0:.1f} с; проверка уточнения: {json.dumps(q, ensure_ascii=False)}")
print(f"   срезано проверкой уточнения {len(qcut)}, из них были VALID в прогоне Andrew {sum(1 for k in qcut if norm(k) in oldv)}; "
      f"время проверки {(d.get('_filter_timings') or {}).get('l2_5_qualifier')} с")
secret["A"] = {"cut": qcut, "kept_trace": [t for t in d.get("_l2_5_qualifier_trace") or [] if t.get("binary") == 1]}
# B
def is_place(w, cache={}):
    if w not in cache:
        ok = bool(GD.countries(w))
        if not ok and GB.enabled():
            ok = any(r.get("fclass") == "A" or (r.get("fclass") == "P" and (r.get("pop") or 0) >= 1000)
                     for r in GB.lookup([w]).get(w, []))
        cache[w] = ok
    return cache[w]
GK = os.environ.get("GEMINI_API_KEY", "")
tot = collections.Counter(); per_seed = collections.defaultdict(lambda: [0, 0, []]); cost = 0.0
for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE 'rl3-%' ORDER BY id").fetchall():
    try:
        dd = load(0, r["id"])
    except Exception:  # noqa: BLE001
        continue
    diag = {norm(x.get("keyword")): str(x.get("reason") or "") for x in (dd.get("_l1_5_diag") or []) if isinstance(x, dict)}
    groups = collections.defaultdict(list)
    for k in dd.get("keywords") or []:
        k = k if isinstance(k, str) else (k or {}).get("keyword", "")
        rs = diag.get(norm(k), "")
        if rs.startswith("main_axes_proven_other_missing:"):
            miss = tuple(sorted({m.split(":", 1)[1] for m in rs.split(":", 1)[1].split(",") if m.startswith("no_proof:") and m.split(":", 1)[1]}))
            if miss:
                groups[miss].append(k)
    cc = ((dd.get("_trace") or {}).get("country") or r["id"].split("-")[1])[:2]
    # q1_0.2: прогоняется выложенная функция целиком (разбор слов сида, места, намерения)
    import logging as _lg, re as _re, time as _tm
    ns.update({"os": os, "time": _tm, "re": _re, "logger": _lg.getLogger("q1v"), "apply_l2_5_filter": apply_l2_5_filter,
               "_build_l2_5_config": lambda: L2_5Config(api_key=GK)})
    allk = [k for ks in groups.values() for k in ks]
    fake = {"keywords": [], "keywords_grey": list(dict.fromkeys(allk)), "anchors": [], "_l1_5_diag": dd.get("_l1_5_diag") or []}
    cutmap = ns["_qualifier_check_pass"](fake, dd.get("seed"), cc, "ru", None, None)
    qs = fake.get("_l2_5_qualifier_stats") or {}
    cost += float(qs.get("cost_usd") or 0)
    tot["всего"] += len(set(allk)); tot["проверено"] += int(qs.get("input") or 0); tot["срезано"] += len(cutmap)
    tot["место — не проверялось"] += int(qs.get("skipped_place") or 0); tot["намерение — не проверялось"] += int(qs.get("skipped_intent") or 0)
    tot["ошибок модели"] += int(qs.get("errors") or 0)
    e = per_seed[dd.get("seed")]; e[0] += len(set(allk)); e[1] += len(cutmap); e[2].extend(list(cutmap)[:30])
    continue
    for miss, ks in groups.items():
        tot["всего"] += len(ks)
        if any(is_place(m) for m in miss):
            tot["место — не проверялось"] += len(ks)
            continue
        cfg = L2_5Config(api_key=GK, region=cc, language="ru", system_prompt=ns["QUAL_PROMPT"].format(missing=", ".join(miss)))
        out = apply_l2_5_filter({"keywords": list(ks), "anchors": []}, dd.get("seed"), True, cfg)
        st = out.get("l2_5_stats") or {}
        cost += float(st.get("cost_usd") or 0)
        cut = [t["keyword"] for t in out.get("_l2_5_trace") or [] if t.get("binary") == 0]
        tot["проверено"] += len(ks); tot["срезано"] += len(cut); tot["ошибок модели"] += int(st.get("l2_5_error") or 0)
        e = per_seed[dd.get("seed")]; e[0] += len(ks); e[1] += len(cut); e[2].extend(cut[:30])
print(f"B) rl3: {dict(tot)}; цена ${cost:.4f}")
for i, (s, (n, c, _)) in enumerate(sorted(per_seed.items(), key=lambda x: -x[1][0]), 1):
    print(f"   сид #{i}: проверено {n}, срезано {c}")
secret["B"] = {s: {"n": n, "cut": c, "sample": smp} for s, (n, c, smp) in per_seed.items()}
payload = gzip.compress(json.dumps({"A": "q1v", **secret}, ensure_ascii=False).encode("utf-8"), 9)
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=3G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W/ws_pub.pem" 2>&1 | tail -1500
