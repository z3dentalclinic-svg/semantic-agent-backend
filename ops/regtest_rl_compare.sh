#!/usr/bin/env bash
# Сравнение двух повторов платной цепочки (rlA → rlB) на одних и тех же заданиях: что стало с ключами с меткой С5
# (geo_exist их больше не проверяет), счётчики geo_exist и L3. Числа — открыто, ключи — зашифрованы.
# Запуск: Actions → Server task → ops/regtest_reason.sh (на VPS от root). Только чтение.
set -euo pipefail
PAIR="rl3 rl12"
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
cat > "$W/rl.py" <<'PY_EOF'
import collections, gzip, json, os, subprocess, sys, tempfile
D, A, B, PUB = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
def load(t):
    out = {}
    for n in os.listdir(os.path.join(D, t)):
        if n.endswith(".json") and not n.startswith("_"):
            r = json.load(open(os.path.join(D, t, n), encoding="utf-8"))
            out[r["id"]] = r
    return out
ra, rb = load(A), load(B)
lines = []; cat = collections.Counter(); tot = collections.Counter()
for jid in sorted(rb):
    a, b = ra.get(jid), rb[jid]
    if not a:
        continue
    print(f"{jid}: geo_exist {A} {a.get('geo_exist_stats')} | {B} {b.get('geo_exist_stats')}")
    print(f"      L3 {A} {a.get('l3_stats')} | {B} {b.get('l3_stats')}")
    for t, r in ((A, a), (B, b)):
        c = collections.Counter(v[0] for v in r["dec"].values())
        print(f"      итог {t}: VALID {c.get('V',0)} GREY {c.get('G',0)} TRASH {c.get('T',0)}")
    lab = set(b.get("c5") or [])
    for kw in sorted(lab):
        x = a["dec"].get(kw); y = b["dec"].get(kw)
        if not x or not y:
            continue
        fx = x[0] + (":" + x[1].replace("_filter", "") if x[0] == "T" else "")
        fy = y[0] + (":" + y[1].replace("_filter", "") if y[0] == "T" else "")
        cat[(fx, fy)] += 1
        lines.append(f"{jid} | {kw} | {fx} → {fy} | {(y[2] or '')[:140]}")
    for kw in sorted(set(a["dec"]) & set(b["dec"]) - lab):     # ключи без метки: что сдвинулось само (L3 и прочее)
        x = a["dec"][kw]; y = b["dec"][kw]
        fx = x[0] + (":" + x[1].replace("_filter", "") if x[0] == "T" else "")
        fy = y[0] + (":" + y[1].replace("_filter", "") if y[0] == "T" else "")
        if fx != fy:
            tot[(fx, fy)] += 1
            lines.append(f"{jid} | без метки | {kw} | {fx} → {fy} | {(y[2] or '')[:140]}")
print("ключи с меткой С5 (до → после):")
for k, v in cat.most_common():
    print(f"   {v:4d}  {k[0]} → {k[1]}")
print("ключи без метки, решение изменилось (до → после):")
for k, v in tot.most_common():
    print(f"   {v:4d}  {k[0]} → {k[1]}")
payload = gzip.compress(json.dumps({"A": A, "B": B, "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(bts):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in bts)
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
set -- $PAIR
/usr/bin/python3 "$W/rl.py" "$D" "$1" "$2" "$W/ws_pub.pem"
