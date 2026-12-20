#!/usr/bin/env bash
# Свои города-тёзки (вопрос «дзержинск» в BY, 20.12): срезы «город в A, а мы парсим B», где у слова есть
# населённый пункт и в стране прогона B. Сколько таких слов и ключей, размеры своего и чужого места.
# Открыто — числа; слова и ключи — зашифрованы.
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
cat > "$W/on.py" <<'PY_EOF'
import collections, gzip, json, os, re, sqlite3, subprocess, sys, tempfile
D, TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
d = os.path.join(D, TAG)
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
pat1 = re.compile(r"Слово '([^']+)' — это город в ([A-Z]{2}), а мы парсим ([A-Z]{2})")
pat2 = re.compile(r"Чужой город: '([^']+)' \(([A-Z, ]+), не ([A-Z]{2})\)")
hits = collections.defaultdict(lambda: {"n": 0, "kw": []})
for n in sorted(os.listdir(d)):
    if not n.endswith(".json") or n.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, n), encoding="utf-8"))
    for kw, (c, by, why) in r["dec"].items():
        if c != "T" or not why:
            continue
        m = pat1.search(why) or pat2.search(why)
        if not m:
            continue
        w, tc = m.group(1), m.group(3).lower()
        h = hits[(w, tc)]
        h["n"] += 1
        if len(h["kw"]) < 3:
            h["kw"].append(r["id"] + " | " + kw)
pop = {}
for (w, tc) in hits:
    own = con.execute("""SELECT MAX(p.pop) FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? AND p.cc=? AND p.fclass='P'
                         AND p.fcode NOT IN ('PPLX','PPLH','PPLQ','PPLW')""", (w, tc.upper())).fetchone()[0]
    big = con.execute("""SELECT p.cc, MAX(p.pop) FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? AND p.fclass='P'
                         AND p.fcode NOT IN ('PPLX','PPLH','PPLQ','PPLW') AND p.cc<>?""", (w, tc.upper())).fetchone()
    pop[(w, tc)] = (own or 0, big[0], big[1] or 0)
rows = [(w, tc, hits[(w, tc)]["n"]) + pop[(w, tc)] + (hits[(w, tc)]["kw"],) for (w, tc) in hits if pop[(w, tc)][0] >= 1000]
rows.sort(key=lambda x: -x[2])
b = collections.Counter()
for w, tc, k, own, bcc, bpop, ex in rows:
    b["от 10 тыс." if own >= 10000 else "1–10 тыс."] += k
print(f"{TAG}: срезов «чужой город» всего {sum(h['n'] for h in hits.values())}; из них у слова есть свой населённый пункт "
      f"от 1 тыс.: слов {len(rows)}, ключей {sum(r[2] for r in rows)}; по размеру своего места: {dict(b)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "own-namesake", "lines": [json.dumps(r, ensure_ascii=False) for r in rows]},
                                   ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/on.py" "$D" "$TAG" "$W/ws_pub.pem"
