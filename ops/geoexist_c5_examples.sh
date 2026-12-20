#!/usr/bin/env bash
# geo_exist и метка С5 в живом прогоне rs5: сколько ключей с меткой С5 срезал geo_exist, каким проходом, и сколько
# стоил бы их разбор в L3 (цена L3 за ключ по этому же прогону). Числа — открыто, примеры ключей — зашифрованы
# открытым ключом рабочей сессии Claude (журнал Actions публичный). Только чтение.
set -euo pipefail
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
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
cat > "$W/ge.py" <<'PY_EOF'
import collections, gzip, json, os, sqlite3, subprocess, sys, tempfile
PUB = sys.argv[1]
RUNS = "/var/data/runs/0"
jobs = json.load(open("/var/data/regtest/jobs_all.json", encoding="utf-8"))
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)
def op_json(rid, op):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = ? ORDER BY id DESC LIMIT 1", (rid, op)).fetchone()
    if not r:
        return None
    p = os.path.join(RUNS, rid, r[0])
    if not os.path.exists(p):
        return None
    with gzip.open(p, "rt", encoding="utf-8") as f:
        return json.load(f)
def kt(k):
    return k if isinstance(k, str) else ((k.get("keyword") or k.get("query") or "") if isinstance(k, dict) else "")
st = collections.Counter(); by = collections.Counter(); lines = []
l3_cost = 0.0; l3_n = 0
for job in jobs:
    d = op_json("rs5-" + job["id"], "filters")
    if not isinstance(d, dict):
        continue
    st["jobs"] += 1
    ls = d.get("l3_stats") or {}
    l3_cost += float(ls.get("cost_usd") or 0)
    for k in ("input_grey", "total", "input", "processed", "keywords", "n"):
        if isinstance(ls.get(k), int):
            l3_n += ls[k]; break
    lab = set(d.get("_c5_intl_keywords") or [])
    tr = {}
    for t in d.get("_geo_exist_trace") or []:
        for kw in t.get("keywords") or []:
            tr[kw] = t
    bl = (d.get("_trace") or {}).get("blocked_keywords") or {}
    for kw, v in bl.items():
        if "geo_exist" not in str((v or {}).get("blocked_by") or ""):
            continue
        st["ge_cut"] += 1
        if kw in lab:
            t = tr.get(kw) or {}
            st["ge_cut_label"] += 1
            by[str(t.get("by") or "?")] += 1
            lines.append(f"{job['id']} | {kw} | хвост «{t.get('tail')}» | {t.get('class')} / {t.get('area')} / {t.get('by')}")
print("заданий", st["jobs"], "| срезано geo_exist", st["ge_cut"], "| из них с меткой С5", st["ge_cut_label"])
print("чем срезаны ключи с меткой:", dict(by))
print("L3 в этом прогоне: стоимость $%.2f; поле числа ключей в l3_stats: %s" % (l3_cost, l3_n))
print("поля l3_stats (пример):", sorted((next((op_json("rs5-" + j["id"], "filters") or {}).get("l3_stats") or {} for j in jobs[:1]) or {}).keys())[:30])
payload = __import__("gzip").compress(json.dumps({"A": "rs5", "B": "ge_c5", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(b):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)
with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt")
    open(kf, "w").write(os.urandom(32).hex())
    open(os.path.join(td, "p.gz"), "wb").write(payload)
    subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", PUB, "-pkeyopt", "rsa_padding_mode:oaep",
                    "-pkeyopt", "rsa_oaep_md:sha256", "-in", kf, "-out", os.path.join(td, "k.enc")], check=True)
    subprocess.run(["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-iter", "200000", "-md", "sha256", "-salt", "-pass",
                    "file:" + kf, "-in", os.path.join(td, "p.gz"), "-out", os.path.join(td, "p.enc")], check=True)
    k64 = _enc2(open(os.path.join(td, "k.enc"), "rb").read())
    p64 = _enc2(open(os.path.join(td, "p.enc"), "rb").read())
print("ENC-KEY2 " + k64)
for i in range(0, len(p64), 3000):
    print("ENC-DATA2 " + p64[i:i + 3000])
print("ENC-END")
PY_EOF
python3 "$W/ge.py" "$W/ws_pub.pem"
