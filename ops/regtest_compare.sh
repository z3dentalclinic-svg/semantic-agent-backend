#!/usr/bin/env bash
# Сравнение двух полных прогонов из кабинета владельца (по умолчанию r3 → rs5): итог фильтров каждого задания
# (VALID / GREY / срезано и каким фильтром) на общих ключах. Числа — открыто; ключи прогонов — только
# зашифрованными открытым ключом рабочей сессии Claude (журнал Actions публичный). Только чтение.
# r3: прогоны «rs3-<задание>», для 9 заданий браузерной части — прогон с тем же сидом в окне 14.12–17.12;
# rs5: прогоны «rs5-<задание>» (rs4 остановлен 18.12: кончились кредиты OpenAI).
set -euo pipefail
A_TAG=rs3
B_TAG=rs5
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
cat > "$W/cmp.py" <<'PY_EOF'
#!/usr/bin/env python3
"""Сравнение полных прогонов (rc_0.1): cmp.py <A_TAG> <B_TAG> <pub.pem>. Задания — /var/data/regtest/jobs_all.json."""
import gzip
import json
import os
import sqlite3
import subprocess
import sys
import tempfile

A_TAG, B_TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
RUNS = "/var/data/runs/0"
T_LO, T_HI = 1797233400, 1797544800
jobs = json.load(open("/var/data/regtest/jobs_all.json", encoding="utf-8"))
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30)


def kt(k):
    if isinstance(k, str):
        return k
    if isinstance(k, dict):
        return k.get("keyword") or k.get("query") or ""
    return ""


def op_json(rid, op):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = ? ORDER BY id DESC LIMIT 1", (rid, op)).fetchone()
    if not r:
        return None
    p = os.path.join(RUNS, rid, r[0])
    if not os.path.exists(p):
        return None
    with gzip.open(p, "rt", encoding="utf-8") as f:
        return json.load(f)


def find_run(tag, job):
    cands = [tag + "-" + job["id"]]
    if tag == "rs3":
        cands += [r[0] for r in db.execute(
            "SELECT id FROM runs WHERE user_id = 0 AND seed = ? AND created_at BETWEEN ? AND ? ORDER BY created_at DESC",
            (job["seed"], T_LO, T_HI))]
    for rid in cands:
        d = op_json(rid, "filters")
        if isinstance(d, dict):
            return rid, d
    return None, None


def decisions(d):
    dec = {}
    for k in d.get("anchors") or []:
        dec[kt(k)] = ["T", ""]
    for k in d.get("keywords") or []:
        dec[kt(k)] = ["V", ""]
    for k in d.get("keywords_grey") or []:
        dec[kt(k)] = ["G", ""]
    bl = (d.get("_trace") or {}).get("blocked_keywords") or {}
    for kw, b in bl.items():
        e = dec.get(kw) or ["T", ""]
        e[1] = str((b or {}).get("blocked_by") or "").replace("_filter", "")
        dec[kw] = e
    dec.pop("", None)
    return dec


tot = {"A": {"V": 0, "jobs": 0}, "B": {"V": 0, "jobs": 0}}
l3_bad = []   # задания, где L3 вернул ошибки (например, кончились кредиты API) — из сравнения исключаются
cats = {"cut": {}, "pass": {}}
by_cc = {}
lines = []
missing = []
n_common = 0
for job in jobs:
    if job.get("relevant"):
        continue
    ra, da = find_run(A_TAG, job)
    rb, dbb = find_run(B_TAG, job)
    if not (da and dbb):
        missing.append(job["id"])
        continue
    if ((da.get("l3_stats") or {}).get("l3_error") or 0) > 0 or ((dbb.get("l3_stats") or {}).get("l3_error") or 0) > 0:
        l3_bad.append(job["id"])
        continue
    # итоги VALID — только по сравниваемым заданиям (оба прогона есть, L3 без ошибок)
    tot["A"]["V"] += len(da.get("keywords") or [])
    tot["A"]["jobs"] += 1
    tot["B"]["V"] += len(dbb.get("keywords") or [])
    tot["B"]["jobs"] += 1
    xa, xb = decisions(da), decisions(dbb)
    for kw in xa.keys() & xb.keys():
        n_common += 1
        x, y = xa[kw], xb[kw]
        if (x[0] == "V") == (y[0] == "V"):
            continue
        if x[0] == "V":
            cat, f = "cut", y[1] or ("grey" if y[0] == "G" else "?")
        else:
            cat, f = "pass", x[1] or ("grey" if x[0] == "G" else "?")
        cats[cat][f] = cats[cat].get(f, 0) + 1
        c = by_cc.setdefault(job["cc"], {"cut": 0, "pass": 0})
        c[cat] += 1
        lines.append(f"{cat} | {job['id']} | {kw} | {x[0]}:{x[1]} → {y[0]}:{y[1]}")
print(f"{A_TAG}: заданий {tot['A']['jobs']}, VALID всего {tot['A']['V']}")
print(f"{B_TAG}: заданий {tot['B']['jobs']}, VALID всего {tot['B']['V']}")
print(f"исключено заданий с ошибками L3: {len(l3_bad)}")
print(f"общих ключей {n_common}; стали VALID {sum(cats['pass'].values())}, перестали {sum(cats['cut'].values())}; "
      f"нет пары: {len(missing)} {missing[:12]}")
for cat, fs in cats.items():
    print(f"  {cat}: " + ", ".join(f"{k}={v}" for k, v in sorted(fs.items(), key=lambda t: -t[1])))
print("  по странам: " + ", ".join(f"{k}: +{v['pass']}/-{v['cut']}" for k, v in sorted(by_cc.items())))
payload = gzip.compress(json.dumps({"A": A_TAG, "B": B_TAG, "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"


def _enc2(b):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)


with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt")
    with open(kf, "w") as f:
        f.write(os.urandom(32).hex())
    with open(os.path.join(td, "p.gz"), "wb") as f:
        f.write(payload)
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
/usr/bin/python3 "$W/cmp.py" "$A_TAG" "$B_TAG" "$W/ws_pub.pem"
