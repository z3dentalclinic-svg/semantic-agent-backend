#!/usr/bin/env bash
# Проверка идеи П18 (2) «слово всегда после одного бренда — часть названия товара» на повторе TAG: какие слова
# по такому правилу стали бы терминами и какие из них — места в гео-базе (их пропуск был бы ошибкой).
# Открыто — числа; слова — зашифрованы.
# Запуск: Actions → Server task → ops/regtest_reason.sh (на VPS от root). Только чтение.
set -euo pipefail
TAG="rp20"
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
cat > "$W/bc.py" <<'PY_EOF'
import collections, gzip, json, os, re, sqlite3, subprocess, sys, tempfile
D, TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
br = {str(x).lower() for x in json.load(open("/opt/fgs/app/brands.json", encoding="utf-8"))["brands"]}
rt = {str(x).lower() for x in json.load(open("/opt/fgs/app/retailers.json", encoding="utf-8"))["retailers"]}
names = br | rt
con = sqlite3.connect("file:/var/data/geobase.sqlite?mode=ro&immutable=1", uri=True)
CYR = re.compile(r"[а-яё]")
d = os.path.join(D, TAG)
res = collections.Counter(); lines = []
for fn in sorted(os.listdir(d)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    seed = set(r["seed"].lower().split())
    tot = collections.Counter(); prv = collections.defaultdict(collections.Counter)
    for kw in r["dec"]:
        ws = re.findall(r"[а-яёa-z0-9-]+", kw.lower())
        for i, w in enumerate(ws):
            if not CYR.search(w) or w in seed:
                continue
            tot[w] += 1
            prv[w][ws[i - 1] if i > 0 else ""] += 1
    for w, n in tot.items():
        if n < 2:
            continue
        b, k = prv[w].most_common(1)[0]
        if k == n and b in names and b not in seed:
            row = con.execute("""SELECT p.cc, MAX(p.pop) FROM name n JOIN place p ON p.gid=n.gid WHERE n.key=? AND p.fclass IN ('P','A')
                                 AND p.fcode NOT IN ('PPLX','PPLH','PPLQ','PPLW')""", (w,)).fetchone()
            place = bool(row and row[1])
            res["место в базе" if place else "не место"] += 1
            decs = collections.Counter(r["dec"][kw][0] for kw in r["dec"] if w in kw.lower().split())
            lines.append(f"{r['id']} | {b} {w} | ×{n} | место: {row[0] if place else '-'} {row[1] if place else ''} | решения сейчас {dict(decs)}")
print(f"{TAG}: слов-«терминов бренда» по правилу: {sum(res.values())}; {dict(res)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "brand-colloc", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/bc.py" "$D" "$TAG" "$W/ws_pub.pem"
