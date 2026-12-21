#!/usr/bin/env bash
# Сравнение двух последних завершённых повторов (rpN-1 → rpN): числа и пробы открыто, ключи прогонов —
# только зашифрованными открытым ключом рабочей сессии Claude (журнал Actions публичный).
# Запуск: Actions → Server task → ops/regtest_diff.sh (на VPS от root).
set -euo pipefail
D=/var/data/regtest
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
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
cat > "$W/diff.py" <<'PY_EOF'
#!/usr/bin/env python3
"""
Сравнение двух повторов (rp_diff_0.1): diff.py <A> <B> <pub.pem>.
Печатает только числа и пробы (мои проверочные фразы). Ключи из прогонов — только зашифрованными открытым ключом
рабочей сессии Claude (base64 между маркерами): журнал Actions публичный.
"""
import base64
import gzip
import json
import os
import subprocess
import sys
import tempfile

BASE_DIR = os.environ.get("REGTEST_DIR", "/var/data/regtest")
A, B, PUB = sys.argv[1], sys.argv[2], sys.argv[3]


def load_tag(tag):
    d = os.path.join(BASE_DIR, tag)
    out = {}
    for n in os.listdir(d):
        if n.endswith(".json") and not n.startswith("_"):
            with open(os.path.join(d, n), encoding="utf-8") as f:
                r = json.load(f)
            out[r["id"]] = r
    st = json.load(open(os.path.join(d, "_status.json"), encoding="utf-8"))
    pr = json.load(open(os.path.join(d, "_probes.json"), encoding="utf-8")) if os.path.exists(os.path.join(d, "_probes.json")) else []
    return out, st, pr


def short(e):
    c, by, why = e
    by = by.replace("_filter", "")
    return c if c != "T" else f"T:{by}:{why[:110]}"


ra, sa, pa = load_tag(A)
rb, sb, pb = load_tag(B)
print(f"A={A} ({sa.get('deployed')}, {sa.get('done')}/{sa.get('total')}, ошибок {len(sa.get('errors', []))}) "
      f"B={B} ({sb.get('deployed')}, {sb.get('done')}/{sb.get('total')}, ошибок {len(sb.get('errors', []))})")
cats = {"cut": {}, "pass": {}, "vg": {}, "moved": {}}
lines = []
n_common = 0
for jid in sorted(set(ra) & set(rb)):
    da, db = ra[jid]["dec"], rb[jid]["dec"]
    for kw in da.keys() & db.keys():
        n_common += 1
        x, y = da[kw], db[kw]
        if x[0] == y[0] and (x[0] != "T" or (x[1] == y[1] and x[2] == y[2])):
            continue
        if x[0] in "VG" and y[0] == "T":
            cat, f = "cut", y[1]
        elif x[0] == "T" and y[0] in "VG":
            cat, f = "pass", x[1]
        elif x[0] in "VG" and y[0] in "VG":
            cat, f = "vg", x[0] + ">" + y[0]
        else:
            cat, f = "moved", x[1] + ">" + y[1]
        f = f.replace("_filter", "")
        cats[cat][f] = cats[cat].get(f, 0) + 1
        lines.append(f"{cat} | {jid} | {kw} | {short(x)} → {short(y)}")
print(f"общих ключей {n_common}; изменений {len(lines)}")
for cat, fs in cats.items():
    print(f"  {cat}: {sum(fs.values())} " + ", ".join(f"{k}={v}" for k, v in sorted(fs.items(), key=lambda t: -t[1])))
print("== пробы (A → B)")
pa_map = {(p["seed"], p["cc"]): p for p in pa}
for p in pb:
    q = pa_map.get((p["seed"], p["cc"]), {"dec": {}})
    print(f"  [{p['cc']}] сид «{p['seed']}»")
    # Только мои проверочные фразы пробы. Сервис в ответе на пробу возвращает и чужие срезанные ключи
    # (из данных прогона с тем же сидом) — их в открытый журнал не печатаем.
    _mine = set(p.get("kws") or [])
    if not _mine:
        print("     (список фраз пробы не сохранён — ключи не печатаются)")
    for kw, y in p["dec"].items():
        if kw not in _mine:
            continue
        x = q["dec"].get(kw)
        mark = " " if x and short(x) == short(y) else "*"
        print(f"   {mark} {kw} | {short(x) if x else '—'} → {short(y)}")
payload = gzip.compress(json.dumps({"A": A, "B": B, "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt")
    with open(kf, "w") as f:
        f.write(os.urandom(32).hex())
    with open(os.path.join(td, "p.gz"), "wb") as f:
        f.write(payload)
    subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", PUB, "-pkeyopt", "rsa_padding_mode:oaep",
                    "-pkeyopt", "rsa_oaep_md:sha256", "-in", kf, "-out", os.path.join(td, "k.enc")], check=True)
    subprocess.run(["openssl", "enc", "-aes-256-cbc", "-pbkdf2", "-iter", "200000", "-md", "sha256", "-salt", "-pass",
                    "file:" + kf, "-in", os.path.join(td, "p.gz"), "-out", os.path.join(td, "p.enc")], check=True)
    # k64 = base64.b64encode(open(os.path.join(td, "k.enc"), "rb").read()).decode()   # до 18.12
    # p64 = base64.b64encode(open(os.path.join(td, "p.enc"), "rb").read()).decode()
    # Base64 в журнале GitHub портится: короткий секрет случайно совпадает с куском строки и заменяется на ***.
    # Поэтому байты пишутся по полбайта кириллическими буквами а–п: секреты (адрес, пользователь, ключи) их не содержат.
    _AL = "абвгдежзийклмноп"
    def _enc2(b):
        return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)
    k64 = _enc2(open(os.path.join(td, "k.enc"), "rb").read())
    p64 = _enc2(open(os.path.join(td, "p.enc"), "rb").read())
print("ENC-KEY2 " + k64)
for i in range(0, len(p64), 3000):
    print("ENC-DATA2 " + p64[i:i + 3000])
print("ENC-END")
PY_EOF
# Пара повторов вручную (например «rp11 rp13»); пусто — два последних завершённых
# PAIR="rl3 rl12"
PAIR="rp20 rp21"   # 21.12 П19: 3 проблемных задания до и после
TAGS=$(for t in $(ls -d $D/rp* 2>/dev/null | sed 's#.*/##' | sort -V); do
  grep -q '"state": "finished"' "$D/$t/_status.json" 2>/dev/null && echo "$t"; done | tail -2 | tr '\n' ' ')
[ -n "$PAIR" ] && TAGS="$PAIR"
set -- $TAGS
[ $# -eq 2 ] || { echo "нужно два завершённых повтора, есть: $TAGS"; exit 0; }
/usr/bin/python3 "$W/diff.py" "$1" "$2" "$W/ws_pub.pem"
