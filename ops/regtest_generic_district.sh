#!/usr/bin/env bash
# Срезы гео в повторе TAG, где срезанное название — общее название района (районы с ним во многих городах / странах,
# geo/districts.is_generic), а города от 1000 жителей с таким названием в общей гео-базе нет («старый город» → ES).
# Сколько их и какие. Открыто — числа; ключи — зашифрованы.
set -uo pipefail
TAG="rp20"
W=$(mktemp -d /tmp/gd-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, logging, os, re, subprocess, sys, tempfile
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
from geo import districts as GD
from geo import geobase as GB
TAG, PUB = sys.argv[1], sys.argv[2]
D = f"/var/data/regtest/{TAG}"
win, multi, best = GB.city_index(1000)
lines = []; cnt = collections.Counter(); words = collections.Counter()
for fn in sorted(os.listdir(D)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(D, fn), encoding="utf-8"))
    for kw, v in r["dec"].items():
        by = (v[1] or "").replace("_filter", "")
        if v[0] != "T" or by not in ("batch_post", "l0", "geo_garbage"):
            continue
        for w in set(re.findall(r"'([^']+)'", v[2])):
            n = w.lower().replace("ё", "е")
            try:
                g = GD.is_generic(n); cs = sorted(GD.countries(n))
            except Exception:  # noqa: BLE001
                g, cs = False, []
            if g and n not in best:
                cnt[by] += 1; words[w] += 1
                lines.append(f"{r['id']} | {kw} | {w} | страны района {cs} | {by}: {v[2][:110]}")
print(f"{TAG}: срезов по общему названию района без города в базе: {sum(cnt.values())} {dict(cnt)}; названий: {len(words)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "generic-district", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=3G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$TAG" "$W/ws_pub.pem" 2>&1 | tail -400
