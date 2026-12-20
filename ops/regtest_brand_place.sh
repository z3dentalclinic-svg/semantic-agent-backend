#!/usr/bin/env bash
# «Бренд + название места» (баг «яндекс сплит», 20.12): срезы повтора TAG, где слово, названное в причине городом
# или районом, стоит сразу после бренда или ритейлера из brands.json / retailers.json сервиса. Открыто — числа,
# ключи — зашифрованы.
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
cat > "$W/bp.py" <<'PY_EOF'
import collections, gzip, json, os, re, subprocess, sys, tempfile
D, TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
br = {str(x).lower() for x in json.load(open("/opt/fgs/app/brands.json", encoding="utf-8"))["brands"]}
rt = {str(x).lower() for x in json.load(open("/opt/fgs/app/retailers.json", encoding="utf-8"))["retailers"]}
names = br | rt
d = os.path.join(D, TAG)
cnt = collections.Counter(); lines = []
for fn in sorted(os.listdir(d)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    for kw, (c, by, why) in r["dec"].items():
        if c != "T" or not why:
            continue
        ws = kw.lower().split()
        for w in re.findall(r"'([^']+)'", why):
            parts = w.split()
            if not parts or parts[0] not in ws:
                continue
            i = ws.index(parts[0])
            prev = ws[i - 1] if i > 0 else ""
            prev2 = " ".join(ws[i - 2:i]) if i > 1 else ""
            if prev in names or prev2 in names:
                cnt[by.replace("_filter", "")] += 1
                lines.append(f"{r['id']} | {kw} | {by.replace('_filter','')}: {why[:120]}")
                break
print(f"{TAG}: срезов «бренд + место»: {sum(cnt.values())}; по фильтрам: {dict(cnt)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "brand+place", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/bp.py" "$D" "$TAG" "$W/ws_pub.pem"
