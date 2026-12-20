#!/usr/bin/env bash
# L1.5, пункт 21 (совет консилиума): сколько ключей срезано по оси объекта «у самого порога» — лучший кандидат
# в соседях объекта не дотянул до COS_OBJECT_HIGH или COS_GAP_MIN на 0,005 / 0,01 / 0,02 (ось действия доказана).
# По сохранённым ответам прогона TAG (кабинет владельца, _l1_5_diag). Открыто — числа; ключи — зашифрованы.
set -uo pipefail
TAG="rl3"
W=$(mktemp -d /tmp/l15e-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
HI, GAP = 0.78, 0.05
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True)
runs = [r[0] for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE ?", (TAG + "-%",))]
tot = collections.Counter(); lines = []; jobs = collections.Counter(); n_trash_obj = 0; n_all = 0
for rid in sorted(runs):
    r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC LIMIT 1", (rid,)).fetchone()
    if not r:
        continue
    try:
        d = json.load(gzip.open(os.path.join("/var/data/runs/0", rid, r[0]), "rt", encoding="utf-8"))
    except Exception:  # noqa: BLE001
        continue
    for e in d.get("_l1_5_diag") or []:
        n_all += 1
        if e.get("label") != "TRASH":
            continue
        rs = e.get("reason") or ""
        if "obj" not in rs.split(":", 1)[-1].split(",")[0:3] and "obj" not in rs:
            continue
        failed = rs.split("axis_unproven:", 1)[-1].split(",")
        if "obj" not in failed or "act" in failed:
            continue
        n_trash_obj += 1
        best = None
        for c in (e.get("obj") or {}).get("all_cos") or []:
            if not c.get("in_neighbors"):
                continue
            miss = max(HI - c["cos_obj"], GAP - c["gap"], 0.0)
            if best is None or miss < best[0]:
                best = (miss, c)
        if best is None:
            continue
        for m in (0.005, 0.01, 0.02):
            if best[0] <= m:
                tot[m] += 1
        if best[0] <= 0.02:
            jobs[rid.split("-", 1)[1]] += 1
            other = [x for x in failed if x.startswith("other")]
            lines.append(f"{rid} | {e['keyword']} | недобор {best[0]:.3f} | {best[1]['lemma']} obj={best[1]['cos_obj']} gap={best[1]['gap']} | other={'нет' if not other else 'не доказано'}")
print(f"{TAG}: ключей L1.5 {n_all}; срезано только по объекту (действие доказано): {n_trash_obj}")
print("у порога (недобор ≤ 0,005 / 0,01 / 0,02):", tot[0.005], tot[0.01], tot[0.02], "; заданий:", len(jobs))
payload = gzip.compress(json.dumps({"A": TAG, "B": "edge", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
