#!/usr/bin/env bash
# Улицы с номером дома (баг «дзержинского 3б», 20.12): ключи повтора TAG, где за словом идёт номер дома, — решение,
# фильтр и упоминает ли причина среза это слово. Открыто — только числа; ключи и причины — зашифрованы.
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
cat > "$W/sn.py" <<'PY_EOF'
import collections, gzip, json, os, re, subprocess, sys, tempfile
D, TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
d = os.path.join(D, TAG)
NUM = re.compile(r"\d{1,4}[а-яa-z]?(/\d{1,4}[а-яa-z]?)?$")
WORD = re.compile(r"[а-яё]{4,}$")
cnt, lines = collections.Counter(), []
for n in sorted(os.listdir(d)):
    if not n.endswith(".json") or n.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, n), encoding="utf-8"))
    seedw = set(r["seed"].lower().split())
    for kw, (c, by, why) in r["dec"].items():
        ws = kw.lower().split()
        hit = [ws[i] for i in range(len(ws) - 1) if WORD.match(ws[i]) and NUM.match(ws[i + 1]) and ws[i] not in seedw]
        if not hit:
            continue
        named = c == "T" and any(h in (why or "") for h in hit)
        cnt[(c, by.replace("_filter", ""), "причина про это слово" if named else "")] += 1
        lines.append(f"{r['id']} | {kw} | {c}:{by.replace('_filter', '')}:{(why or '')[:170]} | слово+номер: {', '.join(hit)}")
print(f"{TAG}: ключей «слово + номер дома»: {len(lines)}")
for k, v in sorted(cnt.items(), key=lambda x: -x[1]):
    print(f"   {v:6d}  {k[0]} | {k[1]} | {k[2]}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "street+num", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/sn.py" "$D" "$TAG" "$W/ws_pub.pem"
