#!/usr/bin/env bash
# Перепись причин срезов в последнем завершённом повторе (rpN): сколько ключей срезано по каждой причине,
# и ключи с причиной REASON — только зашифрованными открытым ключом рабочей сессии Claude (журнал Actions публичный).
# Запуск: Actions → Server task → ops/regtest_reason.sh (на VPS от root). Только чтение.
set -euo pipefail
REASON="область чужого города"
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
cat > "$W/rs.py" <<'PY_EOF'
#!/usr/bin/env python3
import collections, gzip, json, os, re, subprocess, sys, tempfile
D, TAG, REASON, PUB = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
d = os.path.join(D, TAG)
cnt, byjob, lines = collections.Counter(), collections.Counter(), []
for n in sorted(os.listdir(d)):
    if not n.endswith(".json") or n.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, n), encoding="utf-8"))
    for kw, (c, by, why) in r["dec"].items():
        if c != "T":
            continue
        k = by.replace("_filter", "") + ": " + re.sub(r"[:(\[].*", "", why or "").strip()[:60]
        cnt[k] += 1
        if REASON in (why or ""):
            byjob[r["id"]] += 1
            lines.append(f"{r['id']} | {kw} | {why[:160]}")
print(f"{TAG}: причины срезов (топ 40)")
for k, v in cnt.most_common(40):
    print(f"   {v:6d}  {k}")
print(f"причина «{REASON}»: {len(lines)} ключей; по заданиям: " + ", ".join(f"{j}={v}" for j, v in sorted(byjob.items())))
payload = gzip.compress(json.dumps({"A": TAG, "B": REASON, "lines": [f"cut | {x}" for x in lines]}, ensure_ascii=False).encode("utf-8"), 9)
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
TAG=$(for t in $(ls -d $D/rp* 2>/dev/null | sed 's#.*/##' | sort -V); do
  if grep -q '"state": "finished"' "$D/$t/_status.json" 2>/dev/null; then echo "$t"; fi; done | tail -1)
[ -n "$TAG" ] || { echo "нет завершённых повторов"; exit 0; }
/usr/bin/python3 "$W/rs.py" "$D" "$TAG" "$REASON" "$W/ws_pub.pem"
