#!/usr/bin/env bash
# «старый город» (21.12): какие названия батч-фильтр режет как чужой город, хотя это общее название района
# (районы с ним в 3+ городах или 2+ странах), а города от 1000 жителей с таким названием в общей гео-базе нет —
# название есть только в старой базе городов (geonamescache, вместе с районами городов — PPLX).
# Часть A — все такие названия базы (открыто: это названия мест, не данные прогонов).
# Часть B — срезы батч-фильтра по ним в сохранённых повторах (числа открыто, ключи — зашифрованы).
# Только чтение.
set -uo pipefail
W=$(mktemp -d /tmp/gdc-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, contextlib, gzip, io, json, logging, os, re, subprocess, sys, tempfile
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
from geo import districts as GD
from geo import geobase as GB
PUB = sys.argv[1]
with contextlib.redirect_stdout(io.StringIO()):
    from geo import generate_geo_blacklist_full
    legacy = generate_geo_blacklist_full() or {}
win, multi, best = GB.city_index(1000)
idx = {k.lower().strip(): v for k, v in legacy.items()}
idx.update(win)                                     # как в батч-фильтре (FIX #A)

def hit(name):
    vs = {name, name.replace("ё", "е")}
    if any(v in best for v in vs):
        return False
    try:
        return any(GD.is_generic(v) for v in vs)
    except Exception:  # noqa: BLE001
        return False

U = sorted(n for n in idx if hit(n))
print(f"A. названий в базе городов батч-фильтра: {len(idx)}; общих названий районов без города от 1000 в гео-базе: {len(U)}")
cyr = [n for n in U if re.search(r"[а-яё]", n)]
print(f"   из них кириллицей: {len(cyr)}")
lk = GB.lookup(cyr[:400]) if cyr else {}
for n in cyr[:400]:
    rows = sorted(lk.get(n, []), key=lambda r: -(r.get("pop") or 0))
    pl = "; ".join(f"{r['cc']} {r['fcode']} {r['pop']}" for r in rows[:2]) or "мест нет"
    try:
        cs = sorted(GD.countries(n))
    except Exception:  # noqa: BLE001
        cs = []
    print(f"   {n} | старая база: {idx.get(n)} | гео-база: {pl} | район в странах {cs[:8]}")

D = "/var/data/regtest"
tags = [t for t in os.listdir(D) if os.path.isdir(os.path.join(D, t))]
rp = sorted((t for t in tags if re.fullmatch(r"rp\d+", t)
             and sum(1 for f in os.listdir(os.path.join(D, t)) if f.endswith(".json") and not f.startswith("_")) >= 250),
            key=lambda t: int(t[2:]))
use = ([rp[-1]] if rp else []) + [t for t in ("rl12", "rl3") if t in tags]
RX = re.compile(r"Слово '([^']+)' — это город в ([A-Z]{2})")
lines = []
for TAG in use:
    cnt = collections.Counter(); jobs = set(); names = collections.Counter()
    for fn in sorted(os.listdir(os.path.join(D, TAG))):
        if not fn.endswith(".json") or fn.startswith("_"):
            continue
        r = json.load(open(os.path.join(D, TAG, fn), encoding="utf-8"))
        for kw, v in r["dec"].items():
            if v[0] != "T" or "batch_post" not in (v[1] or ""):
                continue
            m = RX.search(v[2] or "")
            if not m or not hit(m.group(1).lower()):
                continue
            cnt[r["cc"]] += 1; jobs.add(r["id"]); names[m.group(1)] += 1
            lines.append(f"{TAG} | {r['id']} | {kw} | {m.group(1)} → {m.group(2)}")
    print(f"B. {TAG}: срезов {sum(cnt.values())} в {len(jobs)} заданиях; по странам {dict(cnt)}; названий {len(names)}")
payload = gzip.compress(json.dumps({"A": "gd-city", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
  -p MemoryMax=3G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W/ws_pub.pem" 2>&1 | tail -600
