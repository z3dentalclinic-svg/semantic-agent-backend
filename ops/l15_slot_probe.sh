#!/usr/bin/env bash
# L1.5 С1: чем «сплит» (объект «кондиционер») отличается от других слов в слоте после действия — на сохранённых
# ключах повтора TAG (задания ONLY). Для каждого слова слота: сколько ключей, сколько раз стоит сразу перед словом
# объекта («сплит кондиционер») и сразу после, частая пара «слово + следующее» и её косинусы E5 к объекту и действию.
# Открыто — числа; слова — зашифрованы.
set -uo pipefail
TAG="rl5"
ONLY="kg-C06 md-C06 kz-C06 ua-C06"
W=$(mktemp -d /tmp/l15p-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, logging, os, subprocess, sys, tempfile
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
from filters import l1_5_filter_v2 as L
from filters.e5_model import get_e5_word_embedding as emb, e5_cosine_sim as cos
TAG, ONLY, PUB = sys.argv[1], sys.argv[2].split(), sys.argv[3]
lines = []
for jid in ONLY:
    r = json.load(open(f"/var/data/regtest/{TAG}/{jid}.json", encoding="utf-8"))
    seed = r["seed"]; dec = r["dec"]
    st = L._extract_seed_structure(seed)
    oa, aa = st.get("object_anchor"), st.get("action_anchor")
    asyn = L._get_synonyms(aa) if aa else set()
    excl = set(st.get("content_lemmas") or []) - {oa}
    valid = [k for k, v in dec.items() if v[0] == "V"]
    grey = [k for k, v in dec.items() if v[0] == "G" or v[1] == "l1_5"]
    slot = L._build_object_slot(valid + grey, aa, asyn, oa, excl, min_freq=2)
    allk = list(dec)
    eo, ea = emb(oa), emb(aa)
    for x in sorted(slot):
        n = pre = post = 0; nxt = collections.Counter()
        for kw in allk:
            t = L._tokenize(kw)
            pos = [i for i, w in enumerate(t) if x in L._token_lemmas(w)]
            if not pos:
                continue
            n += 1
            for i in pos:
                if i + 1 < len(t):
                    nxt[t[i + 1]] += 1
                    if oa in L._token_lemmas(t[i + 1]):
                        pre += 1
                if i > 0 and oa in L._token_lemmas(t[i - 1]):
                    post += 1
        ex = emb(x); c1 = (cos(eo, ex), cos(ea, ex)) if ex is not None else (0, 0)
        big = nxt.most_common(1)[0] if nxt else ("", 0)
        eb = emb(x + " " + big[0]) if big[0] else None
        c2 = (cos(eo, eb), cos(ea, eb)) if eb is not None else (0, 0)
        geo = any("Geox" in str(p.tag) for p in L._parse_all(x))
        lines.append(f"{jid} | {x} | ключей {n} | перед объектом {pre} | после объекта {post} | пара «{x} {big[0]}» ×{big[1]} | "
                     f"слово obj={c1[0]:.3f} act={c1[1]:.3f} | пара obj={c2[0]:.3f} act={c2[1]:.3f} | geox={geo}")
    print(jid, "объект", "задан" if oa else "-", "слот:", len(slot))
payload = gzip.compress(json.dumps({"A": TAG, "B": "slotprobe", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(b):
    return "".join(_AL[v >> 4] + _AL[v & 15] for v in b)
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
  -p MemoryMax=3G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$TAG" "$ONLY" "$W/ws_pub.pem" 2>&1 \
  | grep -vE "DIAG|SharedModel|^\[E5" | tail -400
