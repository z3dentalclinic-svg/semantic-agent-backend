#!/usr/bin/env bash
# Аудит текстов причин срезов в повторе TAG (баг 8 — неверные причины в отчёте): все различные причины с числом
# ключей (без самих ключей) и для причин «район 'X'» — есть ли X в гео-базе населённым пунктом и какого размера.
# Открыто — только числа; тексты причин (в них слова ключей) — зашифрованы открытым ключом рабочей сессии Claude.
# Запуск: Actions → Server task → ops/regtest_reason.sh (на VPS от root). Только чтение.
set -euo pipefail
TAG="rp13"
D=/var/data/regtest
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
cat > "$W/ra.py" <<'PY_EOF'
import collections, gzip, json, os, re, sqlite3, subprocess, sys, tempfile
D, TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
d = os.path.join(D, TAG)
cnt = collections.Counter()
jobs_by = collections.defaultdict(set)
for n in sorted(os.listdir(d)):
    if not n.endswith(".json") or n.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, n), encoding="utf-8"))
    for kw, (c, by, why) in r["dec"].items():
        if c != "T":
            continue
        k = (by.replace("_filter", ""), (why or "")[:220])
        cnt[k] += 1
        jobs_by[k].add(r["cc"] if "cc" in r else r["id"][:2])
words = set()
for (by, why) in cnt:
    for m in re.finditer(r"район '([^']+)'", why):
        words.add(m.group(1))
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
geo = {}
for w in sorted(words):
    row = con.execute("""SELECT p.cc, MAX(p.pop), p.fcode FROM name n JOIN place p ON p.gid=n.gid
                         WHERE n.key=? AND p.fclass='P' AND p.fcode NOT IN ('PPLX','PPLH','PPLQ','PPLW')""", (w,)).fetchone()
    geo[w] = [row[0], row[1], row[2]] if row and row[1] is not None else None
print(f"{TAG}: различных причин {len(cnt)}, ключей {sum(cnt.values())}; слов в «район 'X'»: {len(words)}, "
      f"из них населённых пунктов от 15 тыс.: {sum(1 for w in words if geo.get(w) and (geo[w][1] or 0) >= 15000)}")
payload = gzip.compress(json.dumps({"tag": TAG, "reasons": [[by, why, v, sorted(jobs_by[(by, why)])] for (by, why), v in cnt.items()],
                                    "geo": geo}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/ra.py" "$D" "$TAG" "$W/ws_pub.pem"
