#!/usr/bin/env bash
# Проверка правки спеллера sp_0.2 (23.12): какие исправления сидов Яндекс.Спеллера перестанут применяться, потому что
# исправляемое слово есть в словаре («сто дубай» → «стоп дубай»). Сиды: задания регресс-прогона + прогоны кабинета.
# Открыто — числа; сиды и правки — зашифрованы. Бесплатно (спеллер Яндекса).
set -uo pipefail
W=$(mktemp -d /tmp/spk-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
for f in /var/data/regtest/rs5/jobs.json /var/data/regtest/ae1/jobs.json; do [ -f "$f" ] && cp "$f" "$W/$(basename $(dirname $f)).json"; done
cat > "$W/p.py" <<'PY_EOF'
import gzip, json, os, sqlite3, subprocess, sys, tempfile, time, urllib.parse, urllib.request, glob
W = sys.argv[1]
import pymorphy3
m = pymorphy3.MorphAnalyzer(lang="ru")
seeds = []
for f in glob.glob(os.path.join(W, "*.json")):
    try:
        seeds += [j["seed"] for j in json.load(open(f, encoding="utf-8")) if j.get("seed")]
    except Exception:  # noqa: BLE001
        pass
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True); db.row_factory = sqlite3.Row
cols = [r[1] for r in db.execute("PRAGMA table_info(runs)")]
if "seed" in cols:
    seeds += [r["seed"] for r in db.execute("SELECT seed FROM runs WHERE user_id != 0 AND seed IS NOT NULL ORDER BY created_at DESC LIMIT 400")]
seeds = list(dict.fromkeys(s.strip().lower() for s in seeds if s and s.strip()))
print("сидов:", len(seeds), "| столбцы runs:", [c for c in cols if c in ("seed", "region", "language")])
blocked, kept, errs = [], [], 0
for s in seeds:
    try:
        url = "https://speller.yandex.net/services/spellservice.json/checkText?" + urllib.parse.urlencode({"text": s, "lang": "ru", "options": 0})
        res = json.loads(urllib.request.urlopen(url, timeout=10).read().decode())
    except Exception:  # noqa: BLE001
        errs += 1; continue
    for e in res:
        w, sug = e.get("word", ""), (e.get("s") or [""])[0]
        if not sug:
            continue
        known = m.word_is_known(w.lower())
        (blocked if known else kept).append([s, w, sug])
    time.sleep(0.15)
print(f"ошибок запроса: {errs} | правок спеллера: {len(blocked) + len(kept)} | больше не применяются (слово из словаря): {len(blocked)} | применяются как раньше: {len(kept)}")
payload = gzip.compress(json.dumps({"A": "spk", "B": len(blocked), "lines": [], "blocked": blocked, "kept": kept}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(b):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)
with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt"); open(kf, "w").write(os.urandom(32).hex())
    open(os.path.join(td, "p.gz"), "wb").write(payload)
    subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", f"{W}/ws_pub.pem", "-pkeyopt", "rsa_padding_mode:oaep",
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p MemoryMax=1G \
  /opt/fgs/venv/bin/python -u "$W/p.py" "$W" 2>&1 | tail -400
