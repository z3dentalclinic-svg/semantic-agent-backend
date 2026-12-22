#!/usr/bin/env bash
# Проба пункта 3 (22.12): Google не дал идей по сиду прогона RID. Сколько идей даст планировщик, если вместо сида дать ему
# лучшие ключи парсера этого же прогона (до 20 — предел Google): сначала ключи с частотой из планировщика (по убыванию),
# затем самые короткие VALID со всеми словами сида. Открыто — числа; затравки и идеи — зашифрованы. Google Ads API
# бесплатный, кабинет только читается.
set -uo pipefail
RID="r_b1a04c0a6375221d2e"
W=$(mktemp -d /tmp/pfp-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import asyncio, gzip, json, logging, os, re, sqlite3, subprocess, sys, tempfile
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
RID, PUB = sys.argv[1], sys.argv[2]
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
run = db.execute("SELECT * FROM runs WHERE id = ?", (RID,)).fetchone()
fo = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC", (RID,)).fetchone()
with gzip.open(os.path.join("/var/data/runs", str(run["user_id"]), RID, fo["file"]), "rt", encoding="utf-8") as fh:
    d = json.load(fh)
seed = d.get("seed") or run["seed"]
norm = lambda s: " ".join((s or "").lower().replace("ё", "е").split())
valid = [k if isinstance(k, str) else (k or {}).get("keyword", "") for k in (d.get("keywords") or [])]
met = (d.get("planner") or {}).get("metrics") or {}
vol = {norm(k): (v or {}).get("volume") or 0 for k, v in met.items() if isinstance(v, dict)}
stems = [w[:5] for w in norm(seed).split() if len(w) > 3]
full = [k for k in valid if all(s in norm(k) for s in stems)]
by_vol = sorted([k for k in valid if vol.get(norm(k), 0) > 0], key=lambda k: -vol[norm(k)])
seeds = []
for k in by_vol + sorted(full, key=len):
    if k not in seeds:
        seeds.append(k)
    if len(seeds) >= 20:
        break
print(f"VALID в прогоне {len(valid)}; с частотой из планировщика {len(by_vol)}; со всеми словами сида {len(full)}; затравок {len(seeds)}")
from utils import keyword_planner as KP
import httpx
async def ideas_for(kws, cc="kz"):
    async with httpx.AsyncClient() as client:
        base = await KP._targeting(client, cc, "ru")
        base["keywordSeed"] = {"keywords": kws}
        base["pageSize"] = KP.IDEAS_PAGE_SIZE
        out, token, pages = [], None, 0
        while pages < KP.IDEAS_MAX_PAGES:
            body = dict(base)
            if token:
                body["pageToken"] = token
            data = await KP._post(client, "customers/%s:generateKeywordIdeas" % KP._customer_id(), body)
            pages += 1
            for it in data.get("results") or []:
                m = KP._metric_row(it.get("keywordIdeaMetrics"))
                out.append((" ".join(str(it.get("text") or "").split()), m.get("volume")))
            token = data.get("nextPageToken")
            if not token:
                break
        return out
res = {}
async def all_three():
    out = {}
    for label, kws in (("20 лучших ключей парсера", seeds), ("10 лучших", seeds[:10]), ("5 лучших", seeds[:5])):
        try:
            out[label] = (kws, await ideas_for(kws))
        except Exception as e:  # noqa: BLE001
            out[label] = (kws, e)
    return out
for label, (kws, ideas) in asyncio.run(all_three()).items():
    if isinstance(ideas, Exception):
        print(f"   {label}: ошибка {str(ideas)[:200]}")
        continue
    pk = {norm(k) for k in valid} | {norm(k) for k in (d.get("_trace") or {}).get("blocked_keywords", {})}
    new = [(t, v) for t, v in ideas if norm(t) not in pk]
    rel = [(t, v) for t, v in new if any(s in norm(t) for s in ("англ", "english", "ағылш", "агылш"))]
    withvol = [(t, v) for t, v in new if (v or 0) > 0]
    print(f"   {label}: идей {len(ideas)}, новых (нет в парсере) {len(new)}, из новых со словом «английский» {len(rel)}, с частотой > 0 {len(withvol)}")
    res[label] = {"seeds": kws, "new": new[:300], "rel": rel[:300]}
payload = gzip.compress(json.dumps({"A": "pfp", "res": res}, ensure_ascii=False).encode("utf-8"), 9)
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=2G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$RID" "$W/ws_pub.pem" 2>&1 | tail -400
