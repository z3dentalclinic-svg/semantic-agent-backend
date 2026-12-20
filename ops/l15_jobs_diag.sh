#!/usr/bin/env bash
# L1.5: разбор решений по заданиям, чей сид содержит одну из подстрок SEEDSUB, в прогоне TAG (кабинет владельца,
# прогоны «<TAG>-<id>», поле _l1_5_diag): метки, способы доказательства объекта, якоря сида. Открыто — числа;
# ключи — зашифрованы.
set -uo pipefail
TAG="rl3"
SEEDSUB="ртх|rtx|айфон"
W=$(mktemp -d /tmp/l15j-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
cat > "$W/a.py" <<'PY_EOF'
import collections, gzip, json, os, sqlite3, subprocess, sys, tempfile
TAG, PUB, SUB = sys.argv[1], sys.argv[2], [x for x in sys.argv[3].split("|") if x]
jobs = json.load(open("/var/data/regtest/jobs_all.json", encoding="utf-8"))
sel = {j["id"]: j["seed"] for j in jobs if any(s in j["seed"].lower() for s in SUB)}
print("заданий с подстроками:", len(sel), sorted(sel)[:40])
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True)
lines = []
for jid in sorted(sel):
    rid = f"{TAG}-{jid}"
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC LIMIT 1", (rid,)).fetchone()
    if not r:
        continue
    try:
        d = json.load(gzip.open(os.path.join("/var/data/runs/0", rid, r[0]), "rt", encoding="utf-8"))
    except Exception as e:  # noqa: BLE001
        print(jid, "не читается", type(e).__name__); continue
    diag = d.get("_l1_5_diag") or []
    lab = collections.Counter(e.get("label") for e in diag)
    meth = collections.Counter(((e.get("obj") or {}).get("method"), e.get("label")) for e in diag)
    print(jid, "L1.5 ключей", len(diag), dict(lab))
    print("   объект: способ × метка", dict(meth.most_common(8)))
    lines.append(f"{jid} | сид {sel[jid]}")
    for e in diag:
        o = e.get("obj") or {}
        lines.append(f"{jid} | {e['keyword']} | {e.get('label')} | {e.get('reason')} | obj={o.get('reason')} | act={(e.get('act') or {}).get('reason')}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "l15jobs", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/a.py" "$TAG" "$W/ws_pub.pem" "$SEEDSUB"
