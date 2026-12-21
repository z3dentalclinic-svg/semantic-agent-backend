#!/usr/bin/env bash
# Итоги платного прогона всей цепочки TAG (rlN): решения по фильтрам и странам, geo_exist и L3 (число и цена),
# судьба ключей с меткой С5. Числа — открыто; ключи с меткой С5 и их причины — зашифрованы.
# Запуск: Actions → Server task → ops/regtest_reason.sh (на VPS от root). Только чтение.
set -euo pipefail
TAG="rl12"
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
cat > "$W/rs.py" <<'PY_EOF'
import collections, gzip, json, os, subprocess, sys, tempfile
D, TAG, PUB = sys.argv[1], sys.argv[2], sys.argv[3]
d = os.path.join(D, TAG)
st = {}
try:
    st = json.load(open(os.path.join(d, "_status.json"), encoding="utf-8"))
except Exception:
    pass
print(f"{TAG}: {st.get('done')}/{st.get('total')} заданий, ошибок {len(st.get('errors') or [])}, состояние {st.get('state')}")
for e in (st.get("errors") or [])[:10]:
    print("   ошибка:", str(e)[:200])
dec = collections.Counter(); by_cc = collections.defaultdict(collections.Counter); cut_by = collections.Counter()
ge = collections.Counter(); l3 = collections.Counter(); ge_cost = 0.0; l3_cost = 0.0
c5 = collections.Counter(); lines = []; n = 0
bad_ids = []
for fn in sorted(os.listdir(d)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    # только задания, где Gemini отвечал: без GREY после L3 и без немого geo_exist (проверял, но $0 и 0 срезов)
    _g = sum(1 for v in r["dec"].values() if v[0] == "G")
    _ge = r.get("geo_exist_stats") or {}
    if _g or (int(_ge.get("checked") or 0) > 0 and float(_ge.get("cost_usd") or 0) == 0.0):
        bad_ids.append(r["id"])
        continue
    n += 1
    for kw, (c, by, why) in r["dec"].items():
        dec[c] += 1; by_cc[r["cc"]][c] += 1
        if c == "T":
            cut_by[by.replace("_filter", "")] += 1
    g = r.get("geo_exist_stats") or {}
    for k in ("checked", "trash", "c5_skipped"):
        ge[k] += int(g.get(k) or 0)
    ge_cost += float(g.get("cost_usd") or 0)
    s = r.get("l3_stats") or {}
    for k in ("input_grey", "l3_valid", "l3_trash"):
        l3[k] += int(s.get(k) or 0)
    l3_cost += float(s.get("cost_usd") or 0)
    for kw in r.get("c5") or []:
        x = r["dec"].get(kw)
        if not x:
            continue
        f = x[0] + (":" + x[1].replace("_filter", "") if x[0] == "T" else "")
        c5[f] += 1
        lines.append(f"{r['id']} | {kw} | {f} | {(x[2] or '')[:120]}")
print(f"задания без ответа Gemini (не в итогах): {len(bad_ids)}: " + " ".join(sorted(bad_ids)))
tot = sum(dec.values())
print(f"файлов {n}; ключей {tot}: VALID {dec['V']} ({100*dec['V']/max(tot,1):.1f}%), GREY {dec['G']}, TRASH {dec['T']}")
print("срезы по фильтрам: " + ", ".join(f"{k} {v}" for k, v in cut_by.most_common()))
print(f"geo_exist: проверено хвостов {ge['checked']}, срезано {ge['trash']}, пропущено с меткой С5 {ge['c5_skipped']}, цена ${ge_cost:.2f}")
print(f"L3: на входе {l3['input_grey']}, VALID {l3['l3_valid']}, TRASH {l3['l3_trash']}, цена ${l3_cost:.2f}")
print(f"ключей с меткой С5: {sum(c5.values())}; итог: " + ", ".join(f"{k} {v}" for k, v in c5.most_common()))
print("по странам (VALID / всего):")
for cc in sorted(by_cc):
    t = sum(by_cc[cc].values())
    print(f"   {cc}: {by_cc[cc]['V']} / {t} ({100*by_cc[cc]['V']/max(t,1):.1f}%)")
payload = gzip.compress(json.dumps({"A": TAG, "B": "c5", "lines": lines}, ensure_ascii=False).encode("utf-8"), 9)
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
/usr/bin/python3 "$W/rs.py" "$D" "$TAG" "$W/ws_pub.pem"
