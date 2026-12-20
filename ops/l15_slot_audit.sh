#!/usr/bin/env bash
# L1.5 С1 (слот объекта после действия): какие слова правило засчитало объектом в повторе TAG — из сохранённых
# ответов сервиса (кабинет владельца, прогоны «<TAG>-<id>», поле _l1_5_diag). Открыто — числа; слова и ключи — зашифрованы.
set -uo pipefail
TAG="rl5"
FIND="сплит"      # пусто — только засчитанные по слоту; иначе — разбор оси объекта у ключей с этой подстрокой
JOBS="uz-C06 am-C06"
W=$(mktemp -d /tmp/l15s-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
TAG, PUB = sys.argv[1], sys.argv[2]
FIND = sys.argv[3] if len(sys.argv) > 3 else ""
JOBS = set((sys.argv[4] if len(sys.argv) > 4 else "").split())
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True)
runs = [r[0] for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE ?", (TAG + "-%",))]
print(f"{TAG}: прогонов в кабинете: {len(runs)}")
lines = []; tot = collections.Counter(); has = 0
for rid in sorted(runs):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC LIMIT 1", (rid,)).fetchone()
    if not r:
        continue
    p = os.path.join("/var/data/runs/0", rid, r[0])
    try:
        d = json.load(gzip.open(p, "rt", encoding="utf-8"))
    except Exception as e:  # noqa: BLE001
        print(rid, "не читается", type(e).__name__); continue
    diag = d.get("_l1_5_diag")
    if diag is None:
        print(rid, "нет _l1_5_diag; ключи:", sorted(k for k in d if k.startswith("_"))[:20]); continue
    has += 1
    for e in diag:
        o = e.get("obj") or {}
        if FIND:
            if FIND in e["keyword"] and (not JOBS or rid.split("-", 1)[1] in JOBS):
                tot[rid.split("-", 1)[1]] += 1
                ac = [a for a in (o.get("all_cos") or []) if FIND in a.get("lemma", "")]
                lines.append(f"{rid} | {e['keyword']} | {o.get('method')} | {e.get('label')} | {ac}")
            continue
        if o.get("method") == "slot_object":
            tot[rid.split("-", 1)[1]] += 1
            lines.append(f"{rid} | {e['keyword']} | {o.get('matched_lemma')} | {o.get('reason')} | {e.get('label')}")
print(f"с диагностикой: {has}; засчитано по слоту: {sum(tot.values())} {dict(tot)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "slot", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/a.py" "$TAG" "$W/ws_pub.pem" "$FIND" "$JOBS"
