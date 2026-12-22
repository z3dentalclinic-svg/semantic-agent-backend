#!/usr/bin/env bash
# Разбор прогона Andrew в приложении (пользователь 14) за 22.12: операции и время, планировщик (статус/ошибка/счётчики),
# время и счётчики по фильтрам, статистика платных шагов. Открыто — только числа, названия полей и служебные статусы;
# ключи (VALID/GREY с источником, меткой L3 и решениями фильтров) — только зашифрованными. Только чтение.
set -uo pipefail
W=$(mktemp -d /tmp/rin-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import datetime, gzip, json, os, sqlite3, subprocess, sys, tempfile
# PUB = sys.argv[1]; RUNS = "/var/data/runs/0"
PUB = sys.argv[1]; RUNS = "/var/data/runs/14"   # файлы прогонов лежат по пользователю: runs/<user>/<run>/
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
print("run_ops:", [r[1] for r in db.execute("PRAGMA table_info(run_ops)")])
f = lambda t: datetime.datetime.fromtimestamp(float(t or 0), datetime.timezone.utc).strftime("%d.%m %H:%M:%S")
runs = db.execute("SELECT * FROM runs WHERE user_id = 14 AND created_at >= 1797897600 ORDER BY created_at").fetchall()
print("прогонов пользователя 14 за 22.12:", len(runs))
def load(rid, fn):
    p = os.path.join(RUNS, rid, fn or "")
    try:
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:  # noqa: BLE001
        return None
def flat(o, depth=0, pref=""):
    out = {}
    if isinstance(o, dict) and depth < 3:
        for k, v in o.items():
            if isinstance(v, (int, float, bool)) or v is None or (isinstance(v, str) and len(v) <= 80):
                out[pref + k] = v
            elif isinstance(v, dict):
                out.update(flat(v, depth + 1, pref + k + "."))
            elif isinstance(v, (list, str)):
                out[pref + k] = f"<{type(v).__name__} {len(v)}>"
    return out
secret = {}
for r in runs:
    ops = db.execute("SELECT * FROM run_ops WHERE run_id = ? ORDER BY id", (r["id"],)).fetchall()
    print(f"\nпрогон {r['id']} | создан {f(r['created_at'])} | обновлён {f(r['updated_at'])} | страна {r['region']!r} | {r['mode']} | cost ${float(r['cost'] or 0):.4f}")
    for o in ops:
        od = dict(o)
        print("   op:", {k: (f(v) if k.endswith("_at") else v) for k, v in od.items() if k not in ("file",)})
    for o in ops:
        d = load(r["id"], o["file"])
        if not isinstance(d, dict):
            continue
        print(f"   [{o['op']}] поля ответа:", sorted(d.keys())[:80])
        if o["op"] == "parse":
            print("   [parse] числа:", {k: v for k, v in flat(d).items() if not isinstance(v, str) or v.startswith("<")})
        if o["op"] == "filters":
            for key in ("_filter_timings", "_l1_5_stage_timings", "l2_config", "_filters_enabled"):
                if key in d:
                    print(f"   [filters.{key}]", json.dumps(flat(d[key]), ensure_ascii=False)[:1500])
            for st in ((d.get("_trace") or {}).get("stages") or []):
                print("   [stage]", json.dumps({k: v for k, v in (st or {}).items() if isinstance(v, (int, float, str)) and not (isinstance(v, str) and len(v) > 60)}, ensure_ascii=False)[:400])
            for key in ("planner", "_trace", "l2_5_stats", "l3_stats", "geo_exist_stats", "seedless_gate_stats", "l2_stats",
                        "l15_stats", "l1_5_stats", "timings", "_timings", "filter_times"):
                if key in d:
                    print(f"   [filters.{key}]", json.dumps(flat(d[key]), ensure_ascii=False)[:1800])
            sec = {"valid": d.get("keywords"), "grey": d.get("keywords_grey"), "sources": d.get("keywords_sources"),
                   "l3": d.get("_l3_trace"), "blocked": (d.get("_trace") or {}).get("blocked_keywords"),
                   "l25": d.get("_l2_5_trace"), "planner_lists": {k: v for k, v in (d.get("planner") or {}).items() if isinstance(v, list)},
                   "seed": d.get("seed"), "l2": d.get("l2_trace"), "l15": d.get("_l1_5_trace"),
                   "l15diag": d.get("_l1_5_diag"), "l0": d.get("_l0_trace"), "c5i": d.get("_c5_intl_keywords")}
            secret[r["id"]] = sec
            for tk in [k for k in d.keys() if k.startswith("_") and isinstance(d[k], list)]:
                el = d[tk][0] if d[tk] else None
                print(f"   [{tk}] {len(d[tk])} шт., поля:", sorted(el.keys()) if isinstance(el, dict) else type(el).__name__)
payload = gzip.compress(json.dumps({"A": "run-inspect", "runs": secret}, ensure_ascii=False).encode("utf-8"), 9)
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
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W/ws_pub.pem" 2>&1 | tail -2000
