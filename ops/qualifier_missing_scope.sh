#!/usr/bin/env bash
# Сколько VALID-ключей в сохранённых прогонах rl3 (193 задания, с L3) получили VALID, хотя L1.5 не нашёл в них
# уточняющего слова сида («main_axes_proven_other_missing») — то есть сколько ключей уберёт правило «без уточнения сида
# не VALID». Открыто — числа по странам; задания, недостающие слова и ключи — зашифрованы. Только чтение.
set -uo pipefail
W=$(mktemp -d /tmp/qms-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, os, re, sqlite3, subprocess, sys, tempfile
PUB = sys.argv[1]
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
rows = db.execute("SELECT r.id, o.file FROM runs r JOIN run_ops o ON o.run_id = r.id WHERE r.user_id = 0 AND r.id LIKE 'rl3-%' "
                  "AND o.op = 'filters' ORDER BY r.id, o.id").fetchall()
last = {}
for r in rows:
    last[r["id"]] = r["file"]
print("заданий rl3 с ответом фильтров:", len(last))
tot = collections.Counter(); hit = collections.Counter(); jobs_hit = collections.Counter(); out = {}
for rid, fn in sorted(last.items()):
    try:
        with gzip.open(os.path.join("/var/data/runs/0", rid, fn), "rt", encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:  # noqa: BLE001
        continue
    cc = ((d.get("_trace") or {}).get("country") or rid.split("-")[1])[:2]
    norm = lambda s: " ".join((s or "").lower().replace("ё", "е").split())
    diag = {norm(x.get("keyword")): x for x in (d.get("_l1_5_diag") or []) if isinstance(x, dict)}
    valid = [k if isinstance(k, str) else (k or {}).get("keyword", "") for k in (d.get("keywords") or [])]
    tot[cc] += len(valid)
    bad = [(k, str((diag.get(norm(k)) or {}).get("reason", ""))) for k in valid
           if str((diag.get(norm(k)) or {}).get("reason", "")).startswith("main_axes_proven_other_missing")]
    hit[cc] += len(bad)
    if bad:
        jobs_hit[cc] += 1
        out[rid] = {"seed": d.get("seed"), "n_valid": len(valid), "bad": bad[:80], "n_bad": len(bad)}
print("всего VALID:", sum(tot.values()), "| из них без уточнения сида:", sum(hit.values()), "| заданий с такими ключами:", sum(jobs_hit.values()))
for cc in sorted(tot):
    print(f"   {cc}: VALID {tot[cc]}, без уточнения {hit[cc]}, заданий {jobs_hit[cc]}")
payload = gzip.compress(json.dumps({"A": "qms", "jobs": out}, ensure_ascii=False).encode("utf-8"), 9)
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p MemoryMax=2G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W/ws_pub.pem" 2>&1 | tail -3000
