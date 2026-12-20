#!/usr/bin/env bash
# Решения повтора TAG по заданиям с подстрокой JOBSUB в id: сколько ключей на каком шаге, и все ключи с решениями
# (зашифрованы) — чтобы разобрать «купить айфон 16» (C05) и «купить ртх 3060» (C08). Открыто — числа.
set -uo pipefail
TAG="rl7"
JOBSUB="-C05 -C08"
W=$(mktemp -d /tmp/ds-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, os, subprocess, sys, tempfile
TAG, SUBS, PUB = sys.argv[1], sys.argv[2].split(), sys.argv[3]
D = f"/var/data/regtest/{TAG}"
lines = []; per = collections.defaultdict(collections.Counter)
for fn in sorted(os.listdir(D)):
    if not fn.endswith(".json") or fn.startswith("_") or not any(s in fn for s in SUBS):
        continue
    r = json.load(open(os.path.join(D, fn), encoding="utf-8"))
    sfx = r["id"].split("-", 1)[1]
    for k, v in r["dec"].items():
        st = v[0] if v[0] != "T" else "T:" + (v[1] or "").replace("_filter", "")
        per[sfx][st] += 1
        lines.append(f"{r['id']} | {k} | {st} | {(v[2] or '')[:150]}")
for s in sorted(per):
    print(s, dict(per[s].most_common()))
payload = gzip.compress(json.dumps({"A": TAG, "B": "dec", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/p.py" "$TAG" "$JOBSUB" "$W/ws_pub.pem"
