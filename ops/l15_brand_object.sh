#!/usr/bin/env bash
# L1.5: ключи, срезанные по оси объекта (действие доказано), в которых есть бренд из brands.json, стоящий в пакете
# рядом со словом объекта сида («ремонт дайсона» при «пылесос дайсон» в других ключах). Сколько их — чтобы решить,
# считать ли бренд объекта доказательством объекта. По прогону TAG (кабинет, _l1_5_diag). Ключи — зашифрованы.
set -uo pipefail
TAG="rl3"
W=$(mktemp -d /tmp/l15b-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, os, re, sqlite3, subprocess, sys, tempfile
TAG, PUB = sys.argv[1], sys.argv[2]
br = {str(x).lower() for x in json.load(open("/opt/fgs/app/brands.json", encoding="utf-8"))["brands"]}
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True)
runs = [r[0] for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE ?", (TAG + "-%",))]
TOK = re.compile(r"[а-яёa-z0-9-]+")
lines = []; tot = 0; jobs = collections.Counter(); n_obj = 0
for rid in sorted(runs):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC LIMIT 1", (rid,)).fetchone()
    if not r:
        continue
    try:
        d = json.load(gzip.open(os.path.join("/var/data/runs/0", rid, r[0]), "rt", encoding="utf-8"))
    except Exception:  # noqa: BLE001
        continue
    diag = d.get("_l1_5_diag") or []
    allk = [e["keyword"] for e in diag] + [k if isinstance(k, str) else (k.get("keyword") or "") for k in (d.get("keywords") or [])]
    # объект сида: лемма, доказанная substring/lemma в GREY-ключах (самая частая)
    oc = collections.Counter((e.get("obj") or {}).get("matched_lemma") for e in diag
                             if (e.get("obj") or {}).get("method") in ("substring", "lemma"))
    if not oc:
        continue
    obj = oc.most_common(1)[0][0] or ""
    stem = obj[:max(4, len(obj) - 2)]
    near = collections.Counter()
    for k in allk:
        ws = TOK.findall(k.lower())
        pos = [i for i, w in enumerate(ws) if w.startswith(stem)]
        seen = set()
        for i in pos:
            for j in range(max(0, i - 2), min(len(ws), i + 3)):
                if j != i and ws[j] in br:
                    seen.add(ws[j])
        for w in seen:
            near[w] += 1
    nb = {w for w, c in near.items() if c >= 2}
    for e in diag:
        if e.get("label") != "TRASH":
            continue
        failed = (e.get("reason") or "").split("axis_unproven:", 1)[-1].split(",")
        if "obj" not in failed or "act" in failed:
            continue
        n_obj += 1
        ws = TOK.findall(e["keyword"].lower())
        hit = [w for w in ws if w in nb]
        if hit:
            tot += 1; jobs[rid.split("-", 1)[1]] += 1
            lines.append(f"{rid} | {e['keyword']} | бренд {hit[0]} | объект сида {obj}")
print(f"{TAG}: срезано только по объекту: {n_obj}; из них с брендом, который в пакете стоит рядом с объектом: {tot}; заданий: {len(jobs)}")
payload = gzip.compress(json.dumps({"A": TAG, "B": "brand-object", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/a.py" "$TAG" "$W/ws_pub.pem"
