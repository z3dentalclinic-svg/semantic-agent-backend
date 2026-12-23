#!/usr/bin/env bash
# Ход и итоги 10 прогонов ОАЭ (ops/ae_runs_start.sh, метка ae1). Открыто — числа (ключи, цена, время, шаги);
# сиды и ключи с причинами — зашифрованы. Только чтение.
set -uo pipefail
TAG=ae1; OUT=/var/data/regtest/$TAG
echo "служба: $(systemctl is-active regtest-$TAG)"; cat "$OUT/status.json" 2>/dev/null; echo
echo "== журнал"; tail -n 12 "$OUT/progress.log" 2>/dev/null; tail -n 4 "$OUT/runner.out" 2>/dev/null
W=$(mktemp -d /tmp/aes-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, os, sqlite3, subprocess, sys, tempfile, glob
W, OUT = sys.argv[1], sys.argv[2]
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
def kt(k):
    return k if isinstance(k, str) else ((k or {}).get("keyword") or (k or {}).get("query") or "")
secret = {}; tot = collections.Counter()
for path in sorted(glob.glob(os.path.join(OUT, "ae-*.json"))):
    if path.endswith(".l3err.json"):
        continue
    rec = json.load(open(path, encoding="utf-8"))
    rid = rec.get("run_id"); jid = rec.get("id")
    ops = db.execute("SELECT op, file, cost FROM run_ops WHERE run_id = ? ORDER BY id", (rid,)).fetchall()
    cost = sum(float(o["cost"] or 0) for o in ops)
    tot["цена"] += cost
    line = (f"{jid}: шаги {','.join(k + ':' + str(s.get('status')) + '/' + str(int(s.get('ms', 0) / 1000)) + 'с' for k, s in rec.get('steps', {}).items())}"
            f" | сырых {rec.get('raw')} | VALID {rec.get('valid')} GREY {rec.get('grey')} TRASH {rec.get('trash')}"
            f" | L3 вход {rec.get('l3_input')} ошибок {rec.get('l3_error')} | цена ${cost:.4f} | операции {[o['op'] for o in ops]}")
    print(line)
    fo = next((o for o in reversed(ops) if o["op"] == "filters"), None)
    if not fo:
        continue
    with gzip.open(os.path.join("/var/data/runs", "0", rid, fo["file"]), "rt", encoding="utf-8") as fh:
        d = json.load(fh)
    tr = d.get("_trace") or {}
    P = d.get("planner") or {}
    pst = {k: P.get(k) for k in ("status", "error", "ideas", "added", "added_count", "ideas_count", "geo", "language", "no_data") if k in P}
    if not pst:
        pst = {k: (v if not isinstance(v, (list, dict)) else len(v)) for k, v in list(P.items())[:12]}
    ft = d.get("_filter_timings") or {}
    l3 = d.get("l3_stats") or tr.get("l3_stats") or {}
    l25 = d.get("l2_5_stats") or {}
    print(f"   планировщик: {pst}")
    print(f"   время: всего {tr.get('total_time')} | " + ", ".join(f"{k} {v}" for k, v in ft.items() if v))
    print(f"   L3: модель {l3.get('model')} вход {l3.get('input_grey', l3.get('input'))} valid {l3.get('l3_valid')} trash {l3.get('l3_trash')}"
          f" цена {l3.get('cost_usd')} | L2.5 цена {l25.get('cost_usd')} уточнение {(l25.get('qualifier') or {}).get('removed', (l25.get('qualifier') or {}).get('cut'))}")
    srcs = d.get("keywords_sources") or {}
    bl = tr.get("blocked_keywords") or {}
    by_f = collections.Counter(str((v or {}).get("filter") or (v or {}).get("blocked_by") or "?") for v in bl.values())
    print(f"   срезано по фильтрам: {dict(by_f.most_common(12))}")
    cl = next((o for o in reversed(ops) if o["op"] not in ("filters", "parse")), None)
    cinfo = {}
    if cl and cl["file"]:
        try:
            with gzip.open(os.path.join("/var/data/runs", "0", rid, cl["file"]), "rt", encoding="utf-8") as fh:
                cd = json.load(fh)
            cinfo = {"op": cl["op"], "region": cd.get("region") or (cd.get("stats") or {}).get("region"),
                     "clusters": len(cd.get("clusters") or [])}
        except Exception as e:  # noqa: BLE001
            cinfo = {"op": cl["op"], "err": str(e)[:100]}
    print(f"   кластеры: {cinfo}")
    secret[jid] = {"seed": d.get("seed"), "valid": [kt(k) for k in d.get("keywords") or []],
                   "grey": [kt(k) for k in d.get("keywords_grey") or []],
                   "trash": [[k, (v or {}).get("filter") or (v or {}).get("blocked_by"), str((v or {}).get("reason", ""))[:160],
                              (v or {}).get("source")] for k, v in bl.items()],
                   "sources": {k: v for k, v in srcs.items()} if isinstance(srcs, dict) else {},
                   "planner": {k: v for k, v in P.items() if k not in ("metrics",)} if isinstance(P, dict) else {},
                   "cluster": cinfo}
print(f"итого: {dict(tot)}")
payload = gzip.compress(json.dumps({"A": "ae1", "B": len(secret), "lines": [], **secret}, ensure_ascii=False, default=str).encode("utf-8"), 9)
_AL = "абвгдежзийклмноп"
def _enc2(b):
    return "".join(_AL[x >> 4] + _AL[x & 15] for x in b)
with tempfile.TemporaryDirectory() as td:
    kf = os.path.join(td, "k.txt"); open(kf, "w").write(os.urandom(32).hex())
    open(os.path.join(td, "p.gz"), "wb").write(payload)
    subprocess.run(["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey", f"{W}/ws_pub.pem", "-pkeyopt", "rsa_padding_mode:oaep",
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
  /opt/fgs/venv/bin/python -u "$W/p.py" "$W" "$OUT" 2>&1 | tail -3000
