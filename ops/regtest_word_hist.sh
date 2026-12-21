#!/usr/bin/env bash
# История решений по ключам одного задания JOB, где есть подстрока WORD, во всех сохранённых прогонах /var/data/regtest.
# Открыто — только названия прогонов, даты и счётчики решений; сами ключи и причины — зашифрованы. Только чтение.
set -uo pipefail
JOB="ru-C06"
WORD="сплит"
W=$(mktemp -d /tmp/wh-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, datetime, gzip, json, os, subprocess, sys, tempfile
JOB, WORD, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
R = "/var/data/regtest"
lines = []
def kw_of(x):
    if isinstance(x, dict):
        return str(x.get("keyword") or x.get("query") or "")
    return str(x)
tags = sorted((t for t in os.listdir(R) if os.path.isdir(os.path.join(R, t))), key=lambda t: os.path.getmtime(os.path.join(R, t)))
for t in tags:
    d = os.path.join(R, t)
    files = [f for f in os.listdir(d) if f.endswith(".json") and not f.startswith("_") and (f.startswith(JOB) or f.startswith(JOB.upper()))]
    if not files:
        # кабинетные прогоны «<TAG>-<id>»: ищем по id внутри
        files = [f for f in os.listdir(d) if f.endswith(".json") and not f.startswith("_") and JOB in f.lower()]
    when = datetime.datetime.fromtimestamp(os.path.getmtime(d), datetime.timezone.utc).strftime("%m-%d %H:%M")
    if not files:
        print(f"{t} ({when}): нет {JOB}")
        continue
    for fn in files[:2]:
        try:
            r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
        except Exception as e:  # noqa: BLE001
            print(f"{t} ({when}) {fn}: не читается: {type(e).__name__}")
            continue
        cnt = collections.Counter()
        if isinstance(r, dict) and isinstance(r.get("dec"), dict):
            for k, v in r["dec"].items():
                if WORD in k.lower():
                    st = v[0] if v[0] != "T" else "T:" + (v[1] or "").replace("_filter", "")
                    cnt[st] += 1
                    lines.append(f"{t} | {k} | {st} | {(v[2] or '')[:160]}")
            src = "dec"
        else:
            res = r.get("result", r) if isinstance(r, dict) else {}
            for name, st in (("keywords", "V"), ("keywords_grey", "G"), ("anchors", "T")):
                for x in (res.get(name) or []):
                    k = kw_of(x)
                    if WORD in k.lower():
                        why = ""
                        if isinstance(x, dict):
                            why = str(x.get("anchor_reason") or x.get("reason") or x.get("blocked_by") or "")
                        cnt[st] += 1
                        lines.append(f"{t} | {k} | {st} | {why[:160]}")
            src = "lists: " + ",".join(sorted(k for k in (res.keys() if isinstance(res, dict) else []) if k in ("keywords", "keywords_grey", "anchors")))
        print(f"{t} ({when}) {fn} [{src}]: {dict(cnt.most_common())}")
payload = gzip.compress(json.dumps({"A": JOB, "B": "word_hist", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/p.py" "$JOB" "$WORD" "$W/ws_pub.pem"
