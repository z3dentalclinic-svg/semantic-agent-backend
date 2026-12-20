#!/usr/bin/env bash
# Гео-срезы повтора TAG, где срезанное слово стоит внутри фразы сида: между двумя словами сида, справа — существительное
# сида, в промежутке нет предлогов («установка сплит кондиционера» — «сплит» как город Сплит). Сколько таких и какие.
# Открыто — числа; ключи и слова — зашифрованы.
set -uo pipefail
TAG="rp20"
W=$(mktemp -d /tmp/sw-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
M = pymorphy3.MorphAnalyzer()
TAG, PUB = sys.argv[1], sys.argv[2]
D = f"/var/data/regtest/{TAG}"
PREP = {"PREP", "CONJ"}
TOK = re.compile(r"[а-яёa-z0-9-]+")
cache = {}
def lem(w):
    r = cache.get(w)
    if r is None:
        ps = M.parse(w); r = cache[w] = ({p.normal_form for p in ps}, ps[0].tag.POS if ps else None, any("Geox" in str(p.tag) for p in ps[:2]))
    return r
lines = []; cnt = collections.Counter(); jobs = collections.Counter()
for fn in sorted(os.listdir(D)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(D, fn), encoding="utf-8"))
    st = [w for w in TOK.findall(r["seed"].lower())]
    seed_l = set()
    for w in st:
        seed_l |= lem(w)[0]
    seed_noun = {lem(w)[0].__iter__().__next__() for w in st if lem(w)[1] == "NOUN" and not lem(w)[2]}
    seed_noun_all = set()
    for w in st:
        if lem(w)[1] == "NOUN" and not lem(w)[2]:
            seed_noun_all |= lem(w)[0]
    for kw, v in r["dec"].items():
        by = (v[1] or "").replace("_filter", "")
        if v[0] != "T" or by not in ("batch_post", "l0", "geo_garbage", "geo", "geo_exist"):
            continue
        q = re.findall(r"'([^']+)'", v[2])
        ws = TOK.findall(kw.lower())
        for word in set(q):
            parts = word.lower().split()
            for i in range(len(ws) - len(parts) + 1):
                if ws[i:i + len(parts)] != parts:
                    continue
                # ищем слово сида слева и существительное сида справа, промежуток без предлогов
                L = i - 1
                while L >= 0 and not (lem(ws[L])[0] & seed_l) and lem(ws[L])[1] not in PREP:
                    L -= 1
                R = i + len(parts)
                while R < len(ws) and not (lem(ws[R])[0] & seed_l) and lem(ws[R])[1] not in PREP:
                    R += 1
                if L < 0 or R >= len(ws):
                    continue
                if not (lem(ws[L])[0] & seed_l) or not (lem(ws[R])[0] & seed_noun_all):
                    continue
                if R - L - 1 > 3:
                    continue
                cnt[by] += 1; jobs[r["id"]] += 1
                lines.append(f"{r['id']} | {kw} | {word} | {by}: {v[2][:120]}")
                break
print(f"{TAG}: гео-срезов внутри фразы сида: {sum(cnt.values())} {dict(cnt)}; заданий: {len(jobs)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "sandwich", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
