#!/usr/bin/env bash
# П18: какие слова пакетов последнего повтора функция compound_terms (ветка c5-wip) сочла бы термином ниши
# и какие из них — города чужой страны в индексе городов (их батч-фильтр и L0 перестанут резать).
# Числа — открыто; сами слова и задания — только зашифрованными (журнал Actions публичный). Сервис не трогается.
set -euo pipefail
REF=c5-wip
APP=/opt/fgs/app
D=/var/data/regtest
W=$(mktemp -d /tmp/cprobe-XXXXXX); chmod 755 "$W"
trap 'rm -rf "$W"' EXIT
git -C "$APP" fetch --quiet origin "+refs/heads/$REF:refs/remotes/origin/$REF"
SHA=$(git -C "$APP" rev-parse "refs/remotes/origin/$REF")
git -C "$APP" archive "$SHA" | tar -x -C "$W"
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
cat > "$W/cp.py" <<'PY_EOF'
import collections, gzip, json, logging, os, subprocess, sys, tempfile
sys.path.insert(0, os.environ["PROBE_DIR"])
logging.disable(logging.WARNING)
from filters._geo_context import compound_terms
from filters.shared_morph import morph
from geo import geobase
D, PUB = sys.argv[1], sys.argv[2]
tags = [t for t in sorted(os.listdir(D), key=lambda x: (len(x), x)) if t.startswith("rp")
        and '"finished"' in open(os.path.join(D, t, "_status.json"), encoding="utf-8").read()]
TAG = tags[-1]
jobs = json.load(open(os.path.join(D, "jobs_all.json"), encoding="utf-8"))
seed_of = {j["id"]: (j["seed"], j["cc"]) for j in jobs}
winner, multi, best = geobase.city_index(1000)
lines, n_words, n_city = [], 0, 0
for n in sorted(os.listdir(os.path.join(D, TAG))):
    if not n.endswith(".json") or n.startswith("_"):
        continue
    r = json.load(open(os.path.join(D, TAG, n), encoding="utf-8"))
    seed, cc = seed_of.get(r["id"], ("", ""))
    kws = list(r["dec"].keys())
    ct = compound_terms(kws, morph, seed)
    n_words += len(ct)
    for w in sorted(ct):
        own = geobase.own_countries(w, winner, multi)
        cnt = sum(1 for k in kws if w in k.split())
        cut = sum(1 for k in kws if w in k.split() and r["dec"][k][0] == "T")
        is_city = bool(winner.get(w)) and cc not in own
        n_city += is_city
        lines.append(f"{'CITY' if is_city else 'word'} | {r['id']} | {w} | в ключах {cnt}, срезано {cut} | "
                     f"страны {sorted(own)} нас.{best.get(w, 0)}")
print(f"{TAG}: заданий {len(seed_of)}; терминов ниши всего {n_words}, из них город чужой страны {n_city}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "compound", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=2500M -p WorkingDirectory="$W" -E PROBE_DIR="$W" \
  /opt/fgs/venv/bin/python -u "$W/cp.py" "$D" "$W/ws_pub.pem" 2>&1 | grep -vE "DIAG|SharedModel|^\[E5|^\[L0" | tail -200
