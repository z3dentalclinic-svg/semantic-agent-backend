#!/usr/bin/env bash
# Какие задания затронут баги 6 и 7 (код ветки, без выкладки): по сохранённому повтору TAG ищет ключи, где
# (баг 7) слово из списка оккупированных в чужой для Украины стране меняет ответ правила «свой город-тёзка»,
# (баг 6) слово после предлога заменилось бы своим городом. Открыто — числа и номера заданий; ключи — зашифрованы.
# Запуск: Actions → Server task → ops/probe_branch.sh (на VPS от root).
set -euo pipefail
REF=c5-wip
TAG=rp13
APP=/opt/fgs/app
W=$(mktemp -d /tmp/probe-XXXXXX); chmod 755 "$W"
trap 'rm -rf "$W"' EXIT
git -C "$APP" fetch --quiet origin "+refs/heads/$REF:refs/remotes/origin/$REF"
SHA=$(git -C "$APP" rev-parse "refs/remotes/origin/$REF")
git -C "$APP" archive "$SHA" | tar -x -C "$W"
# данные приложения, которых нет в git (если есть): берём из рабочей копии сервиса
for f in districts.json brands.json retailers.json "cis_extended_cities..json"; do
  [ -f "$APP/$f" ] && [ ! -f "$W/$f" ] && cp -a "$APP/$f" "$W/$f" || true
done
chown -R fgs:fgs "$W"
echo "ветка $REF = ${SHA:0:12}; DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED)"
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
cp "$W/ws_pub.pem" "$W/pub.pem"; chown fgs:fgs "$W/pub.pem"
cat > "$W/_aff.py" <<'PY'
import collections, gzip, json, os, re, subprocess, sys, tempfile
sys.path.insert(0, os.environ["PROBE_DIR"])
import logging; logging.disable(logging.WARNING)
from geo import geobase as gb
from filters.batch_post_filter import _RU_LANG_AREA
from filters import geo_garbage_filter as G
from filters._geo_context import p8_variant_of
from filters.shared_morph import morph
D = "/var/data/regtest/" + os.environ["AFF_TAG"]
GEO_DB = gb.l0_geo_db(15000, _RU_LANG_AREA)
W_, M_, B_ = gb.city_index(1000)
own_by_cc = collections.defaultdict(lambda: collections.defaultdict(list))
for n, ccs in GEO_DB.items():
    if len(n) >= 5 and " " not in n and "-" not in n and re.fullmatch(r"[а-яё]+", n):
        for c in ccs:
            own_by_cc[c.lower()][n[:3]].append(n)
city_ok = {}
def own_city(n, cc):
    k = (n, cc)
    if k not in city_ok:
        city_ok[k] = B_.get(n, 0) >= 15000 and cc in gb.own_countries(n, W_, M_, _RU_LANG_AREA)
    return city_ok[k]
PREPS = {"в", "во", "на", "до", "из", "с", "со", "от", "через", "по", "к", "ко", "под", "за", "у"}
def occ(name, own):
    G._OCC_OWN_CACHE.clear()
    return G._occupied_own_city(name, own)
lines, jobs6, jobs7, jobsU = [], collections.Counter(), collections.Counter(), collections.Counter()
for fn in sorted(os.listdir(D)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(D, fn), encoding="utf-8"))
    cc = r["cc"]; seedw = set(r["seed"].lower().split())
    for kw, (c, by, why) in r["dec"].items():
        ws = kw.lower().split()
        # баг 7
        if cc != "ua":
            for w in ws:
                if w in G.OCCUPIED_TERRITORIES:
                    os.environ["OCC_HIST_OFF"] = "1"; old = occ(w, {cc})
                    os.environ["OCC_HIST_OFF"] = "0"; new = occ(w, {cc})
                    if old != new:
                        jobs7[r["id"]] += 1
                        lines.append(f"7 | {r['id']} | {kw} | {w}: свой {old} → {new} | было {c}:{by}")
        # У1: улица с номером дома — только если слово (или его начальная форма) есть в гео-базе
        try:
            from filters._geo_context import street_with_number as _u1
            pos = {}
            for i, x in enumerate(ws):
                pos.setdefault(x, i)
            for w in ws:
                if _u1(w, pos, ws):
                    lem = morph.parse(w)[0].normal_form
                    if gb.lookup([w, lem]) or w in GEO_DB or lem in GEO_DB:
                        jobsU[r["id"]] += 1
                        lines.append(f"У1 | {r['id']} | {kw} | {w} | было {c}:{by}")
        except Exception as e:
            print("У1:", e)
        # баг 6
        for i in range(1, len(ws)):
            if ws[i - 1] not in PREPS or ws[i] in seedw:
                continue
            cands = [x for x in own_by_cc[cc].get(ws[i][:3], ()) if own_city(x, cc)]
            if not cands:
                continue
            v = p8_variant_of(ws[i], cands, morph, GEO_DB)
            if v:
                jobs6[r["id"]] += 1
                lines.append(f"6 | {r['id']} | {kw} | {ws[i]} → {v} | было {c}:{by}")
print(f"баг 7: ключей {sum(jobs7.values())}, заданий {len(jobs7)}: " + " ".join(sorted(jobs7)))
print(f"баг 6: ключей {sum(jobs6.values())}, заданий {len(jobs6)}: " + " ".join(sorted(jobs6)))
print(f"У1: ключей {sum(jobsU.values())}, заданий {len(jobsU)}: " + " ".join(sorted(jobsU)))
payload = gzip.compress(json.dumps({"A": "aff", "B": os.environ["AFF_TAG"], "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(b):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)
with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt"); open(kf, "w").write(os.urandom(32).hex())
    open(os.path.join(td, "p.gz"), "wb").write(payload)
    PUB = os.path.join(os.environ["PROBE_DIR"], "pub.pem")
    subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", PUB, "-pkeyopt", "rsa_padding_mode:oaep",
                    "-pkeyopt", "rsa_oaep_md:sha256", "-in", kf, "-out", os.path.join(td, "k.enc")], check=True)
    subprocess.run(["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-iter", "200000", "-md", "sha256", "-salt", "-pass",
                    "file:" + kf, "-in", os.path.join(td, "p.gz"), "-out", os.path.join(td, "p.enc")], check=True)
    k64 = _enc2(open(os.path.join(td, "k.enc"), "rb").read()); p64 = _enc2(open(os.path.join(td, "p.enc"), "rb").read())
print("ENC-KEY2 " + k64)
for i in range(0, len(p64), 3000):
    print("ENC-DATA2 " + p64[i:i + 3000])
print("ENC-END")
PY
chown fgs:fgs "$W/_aff.py"
chmod -R a+rX /var/data/regtest/$TAG 2>/dev/null || true
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=2500M -p WorkingDirectory="$W" -E PROBE_DIR="$W" -E AFF_TAG="$TAG" \
  /opt/fgs/venv/bin/python -u "$W/_aff.py" 2>&1 | grep -vE "DIAG|SharedModel|CategoryMismatch|^\[E5|^\[L0_|^\[L0 " | tail -400
