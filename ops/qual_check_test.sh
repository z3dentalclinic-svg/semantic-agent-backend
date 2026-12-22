#!/usr/bin/env bash
# Проба пункта 1 (22.12, Andrew «да»): проверка смысла для ключей «главные слова есть, уточнения сида нет» (L1.5:
# main_axes_proven_other_missing). Модель — та же, что у L2.5 (Gemini Flash-Lite), промпт называет недостающее слово.
# Наборы: шум прогона Andrew (KZ, «школа …») и такие же VALID-ключи из сохранённых прогонов rl3 (нормальные и шумные).
# Слова-места (есть в гео-базе) не проверяются — это дело гео-правил. Открыто — числа; сиды и ключи — зашифрованы.
# Платно: несколько сотен ключей через Flash-Lite, около цента. Кабинет только читается.
set -uo pipefail
W=$(mktemp -d /tmp/qct-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import collections, gzip, json, logging, os, re, sqlite3, subprocess, sys, tempfile, time
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
PUB = sys.argv[1]
from filters.l2_5_filter import apply_l2_5_filter, L2_5Config
from geo import geobase as GB
PROMPT = """Проверь список запросов. Дан SEED. Во всех запросах нет слова «{missing}» из SEED. Для каждого запроса вынеси вердикт: 1 или 0.

Ставь 1, если запрос всё равно про то же, что ищут по SEED: слово «{missing}» подразумевается, заменено синонимом, переводом или разновидностью, или его отсутствие не меняет предмет поиска.
Ставь 0, если без слова «{missing}» запрос про другое: другой предмет, другая услуга, другая тема.

Не выдумывай запросу оправданий.
Верни только строку из 1 и 0 через запятую, по числу запросов, без пояснений."""
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
norm = lambda s: " ".join((s or "").lower().replace("ё", "е").split())
def load(uid, rid):
    o = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = 'filters' ORDER BY id DESC", (rid,)).fetchone()
    with gzip.open(os.path.join("/var/data/runs", str(uid), rid, o["file"]), "rt", encoding="utf-8") as fh:
        return json.load(fh)
def groups_of(d):
    diag = {norm(x.get("keyword")): x for x in (d.get("_l1_5_diag") or []) if isinstance(x, dict)}
    g = collections.defaultdict(list)
    for k in d.get("keywords") or []:
        k = k if isinstance(k, str) else (k or {}).get("keyword", "")
        rs = str((diag.get(norm(k)) or {}).get("reason", ""))
        if rs.startswith("main_axes_proven_other_missing:"):
            miss = tuple(sorted({m.split(":", 1)[1] for m in rs.split(":", 1)[1].split(",") if m.startswith("no_proof:")}))
            g[miss].append(k)
    return g
def is_place(w):
    try:
        return any(r.get("fclass") == "A" or (r.get("fclass") == "P" and (r.get("pop") or 0) >= 1000)
                   for r in GB.lookup([w]).get(w, []))
    except Exception:  # noqa: BLE001
        return False
sets = []
d = load(14, "r_b1a04c0a6375221d2e")
for miss, ks in groups_of(d).items():
    sets.append(("шум KZ", d.get("seed"), (d.get("_trace") or {}).get("country") or "kz", miss, ks))
rl = [r["id"] for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE 'rl3-%' ORDER BY id")]
seen_seed = set()
for rid in rl:
    try:
        dd = load(0, rid)
    except Exception:  # noqa: BLE001
        continue
    s = norm(dd.get("seed"))
    if s in seen_seed:
        continue
    for miss, ks in groups_of(dd).items():
        if len(ks) >= 3:
            seen_seed.add(s)
            sets.append(("rl3", dd.get("seed"), (dd.get("_trace") or {}).get("country") or rid.split("-")[1], miss, ks[:40]))
    if len(seen_seed) >= 14:
        break
KEY = os.environ.get("GEMINI_API_KEY", "")
res, cost, tot_n, tot_cut = [], 0.0, 0, 0
for i, (src, seed, cc, miss, ks) in enumerate(sets, 1):
    geo = [m for m in miss if is_place(m)]
    if geo:
        print(f"   #{i} {src} {cc}: {len(ks)} ключей — недостающее слово — место, пропуск")
        res.append({"i": i, "src": src, "seed": seed, "miss": miss, "skip": "geo", "keys": ks})
        continue
    cfg = L2_5Config(api_key=KEY, region=cc, language="ru", system_prompt=PROMPT.format(missing=", ".join(miss)))
    t0 = time.time()
    out = apply_l2_5_filter({"keywords": list(ks), "anchors": []}, seed, True, cfg)
    tr = out.get("_l2_5_trace") or []
    cut = [t["keyword"] for t in tr if t.get("binary") == 0]
    keep = [t["keyword"] for t in tr if t.get("binary") == 1]
    st = out.get("l2_5_stats") or {}
    cost += float(st.get("cost_usd") or 0); tot_n += len(ks); tot_cut += len(cut)
    print(f"   #{i} {src} {cc}: ключей {len(ks)}, срезано {len(cut)}, оставлено {len(keep)}, ошибок {st.get('l2_5_error')}, {time.time() - t0:.1f} с")
    res.append({"i": i, "src": src, "seed": seed, "miss": miss, "cut": cut, "keep": keep})
print(f"итого: ключей {tot_n}, срезано {tot_cut}, цена ${cost:.4f}")
payload = gzip.compress(json.dumps({"A": "qct", "res": res}, ensure_ascii=False).encode("utf-8"), 9)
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=3G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W/ws_pub.pem" 2>&1 | tail -1000
