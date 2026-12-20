#!/usr/bin/env bash
# L0 broken_grammar в повторе TAG: какое слово «не согласуется» с предлогом и в скольких ключах своего задания оно
# встречается («в приору», «на гранту» — модели Lada). Нужно, чтобы решить, считать ли частое в пакете слово
# термином, а не ошибкой грамматики. Открыто — числа; слова и ключи — зашифрованы.
set -uo pipefail
TAG="rp20"
W=$(mktemp -d /tmp/bg-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, os, re, subprocess, sys, tempfile
TAG, PUB = sys.argv[1], sys.argv[2]
D = f"/var/data/regtest/{TAG}"
lines = []; dist = collections.Counter(); only_bg = 0; total = 0
for fn in sorted(os.listdir(D)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(D, fn), encoding="utf-8"))
    kws = list(r["dec"])
    cnt = collections.Counter()
    for k in kws:
        for w in set(re.findall(r"[а-яёa-z0-9-]+", k.lower())):
            cnt[w] += 1
    for k, v in r["dec"].items():
        by = (v[1] or "").replace("_filter", "")
        if v[0] != "T" or by != "l0" or "broken_grammar" not in v[2]:
            continue
        total += 1
        m = re.search(r"а '([^']+)' в", v[2])
        w = m.group(1) if m else "?"
        n = cnt.get(w, 0)
        b = "1" if n <= 1 else "2" if n == 2 else "3-4" if n <= 4 else "5-9" if n <= 9 else "10+"
        dist[b] += 1
        sig = v[2].split(":", 1)[0]
        if sig.count("-") == 1:
            only_bg += 1
        lines.append(f"{r['id']} | {k} | {w} ×{n} | {v[2][:160]}")
print(f"{TAG}: срезов L0 с broken_grammar: {total}; только по нему (без других минусов): {only_bg}")
print("слово в скольких ключах задания:", dict(sorted(dist.items())))
payload = gzip.compress(json.dumps({"A": TAG, "B": "broken-grammar", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/p.py" "$TAG" "$W/ws_pub.pem"
