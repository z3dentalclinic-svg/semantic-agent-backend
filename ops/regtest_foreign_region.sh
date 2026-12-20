#!/usr/bin/env bash
# Пункт 24: пропущенные ключи повтора TAG (V/G после L0), где есть регион первого уровня чужой страны из общей
# гео-базы (region_index ADM1, как в батч-фильтре gb_0.4). Батч-фильтр такие регионы намеренно не режет (совпадения
# с моделями и брендами). Сколько их и какие — чтобы решить, можно ли резать. Открыто — числа; ключи — зашифрованы.
set -uo pipefail
TAG="rp20"
W=$(mktemp -d /tmp/fr-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import pymorphy3
from geo import geobase as GB
M = pymorphy3.MorphAnalyzer()
TAG, PUB = sys.argv[1], sys.argv[2]
D = f"/var/data/regtest/{TAG}"
REG = GB.region_index(("ADM1",))
win, multi, best = GB.city_index(1000)
cache = {}
def feat(w):
    r = cache.get(w)
    if r is None:
        ps = M.parse(w)
        geox = any("Geox" in str(p.tag) for p in ps)
        name = any(("Name" in str(p.tag)) or ("Surn" in str(p.tag)) for p in ps)
        known_plain = bool(ps) and ps[0].is_known and "Geox" not in str(ps[0].tag)
        r = cache[w] = (ps[0].normal_form if ps else w, geox, name, known_plain)
    return r
lines = []; per_region = collections.Counter(); jobs = collections.Counter(); n = 0
for fn in sorted(os.listdir(D)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(D, fn), encoding="utf-8"))
    cc = r["cc"].lower()
    for kw, v in r["dec"].items():
        if v[0] not in ("V", "G"):
            continue
        ws = re.findall(r"[а-яёa-z0-9-]+", kw.lower())
        lem = [feat(w)[0] for w in ws]
        hit = None
        for k in (3, 2, 1):
            for i in range(len(ws) - k + 1):
                for cand in (" ".join(ws[i:i + k]), "-".join(ws[i:i + k]), " ".join(lem[i:i + k])):
                    rc = REG.get(cand)
                    if not rc or cc in rc:
                        continue
                    if k == 1:
                        f = feat(ws[i])
                        if f[3] and not f[1]:
                            continue          # обычное слово без Geox — батч-фильтр такие не берёт
                    hit = (cand, sorted(rc)[:3], feat(ws[i])[2] if k == 1 else False)
                    break
                if hit: break
            if hit: break
        if hit:
            n += 1; per_region[hit[0]] += 1; jobs[r["id"]] += 1
            lines.append(f"{r['id']} | {kw} | {hit[0]} {hit[1]} | имя={hit[2]} | {v[0]}")
print(f"{TAG}: пропущенных ключей с чужим регионом: {n}; регионов: {len(per_region)}; заданий: {len(jobs)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "foreign-region", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
