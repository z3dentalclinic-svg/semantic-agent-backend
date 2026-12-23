#!/usr/bin/env bash
# Проверка правки «формы города сида по месту в базе» (23.12, ОАЭ) ДО выкладки: выложенный geo_garbage (OLD)
# против правленого из ветки c5-wip (NEW, по SHA). A) мои фразы; B) строки базы для названий через дефис;
# C) регрессия на сохранённых прогонах (сырые ключи → оба фильтра): открыто — числа, ключи и сиды — зашифрованы.
# Бесплатно: geo_garbage без LLM.
set -uo pipefail
SHA="${1:-4fc616cc85fe8b522e6c44f4e9339b31fe2cd1c6}"
W=$(mktemp -d /tmp/gsfc-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
curl -fsSL "https://raw.githubusercontent.com/z3dentalclinic-svg/semantic-agent-backend/$SHA/filters/geo_garbage_filter.py" -o "$W/ggf_new.py" \
  || { git clone -q --depth 1 --branch c5-wip https://github.com/z3dentalclinic-svg/semantic-agent-backend.git "$W/repo" && cp "$W/repo/filters/geo_garbage_filter.py" "$W/ggf_new.py"; }
grep -c "_seed_place_forms" "$W/ggf_new.py" || { echo "нет правленого файла"; exit 1; }
# 23.12 (3): правленый модуль кладётся как filters/ в своём каталоге, рядом districts.json — модуль читает его по пути
# от своего файла; без этого у NEW не было районов, и разница OLD/NEW шла от обвязки
mkdir -p "$W/filters" && mv "$W/ggf_new.py" "$W/filters/ggf_new.py" && cp /opt/fgs/app/districts.json "$W/districts.json"
cat > "$W/p.py" <<'PY_EOF'
import collections, gzip, importlib.util, json, logging, os, sqlite3, subprocess, sys, time
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
W = sys.argv[1]
from filters import geo_garbage_filter as OLD
spec = importlib.util.spec_from_file_location("filters.geo_garbage_filter_new", f"{W}/filters/ggf_new.py")
NEW = importlib.util.module_from_spec(spec); spec.loader.exec_module(NEW)
print("NEW: _GID_CANONICAL", len(NEW._GID_CANONICAL), "| 292223 →", NEW._GID_CANONICAL.get(292223))
def run(M, seed, kws, cc):
    d = M.filter_geo_garbage({"keywords": list(kws), "anchors": []}, seed, cc)
    kept = set(k if isinstance(k, str) else k.get("query", "") for k in d.get("keywords") or [])
    return kept, d.get("_blocked_reasons") or {}
PAIRS = [
    ("аренда авто дубай", "аренда авто в дубае недорого", "ae"),
    ("аренда авто дубай", "аренда авто шарджа", "ae"),
    ("купить квартиру в дубае", "купить квартиру дубай марина", "ae"),
    ("купить квартиру в дубае", "купить квартиру в дубае джумейра", "ae"),
    ("купить квартиру в дубае", "купить квартиру абу даби", "ae"),
    ("сто дубай", "сто в дубае", "ae"),
    ("ремонт авто в дубае", "ремонт авто дубай дейра", "ae"),
    ("шиномонтаж дубай", "шиномонтаж в шардже", "ae"),
    ("доставка цветов абу даби", "доставка цветов в абу даби", "ae"),
    ("доставка цветов абу даби", "доставка цветов в абу-даби", "ae"),
    ("доставка цветов абу даби", "доставка цветов в дубае", "ae"),
    ("доставка цветов в бишкеке", "доставка цветов бишкек джал", "kg"),
    ("доставка цветов бишкек", "доставка цветов душанбе", "kg"),
    ("доставка цветов алматы", "доставка цветов алма ата", "kz"),
    ("доставка цветов орел", "доставка цветов в орле", "ru"),
    ("доставка цветов елец", "доставка цветов в ельце", "ru"),
    ("доставка цветов аксай", "доставка цветов в аксае", "kz"),
    ("такси бахчисарай", "такси в бахчисарае недорого", "ua"),
    ("доставка цветов кривой рог", "доставка цветов в кривом роге", "ua"),
    ("стоматология в киеве", "стоматология в киеве оболонь", "ua"),
    ("стоматология киев", "стоматология киев оболонь", "ua"),
    ("стоматология в киеве", "стоматология харьков", "ua"),
    ("доставка цветов тверь", "доставка цветов в твери", "ru"),
    ("доставка цветов гомель", "доставка цветов в гомеле", "by"),
    ("доставка цветов днепр", "доставка цветов в днепре", "ua"),
    ("доставка цветов шарджа", "доставка цветов в шардже", "ae"),
    ("доставка цветов лиепая", "доставка цветов в лиепае", "lv"),
    ("доставка цветов кишинев", "доставка цветов в кишиневе", "md"),
]
print("A) мои фразы: OLD | NEW")
for seed, kw, cc in PAIRS:
    r = []
    for M in (OLD, NEW):
        kept, why = run(M, seed, [kw], cc)
        r.append("ок" if kw in kept else "РЕЖЕТ " + str(why.get(kw, "?"))[:60])
    print(f"   {cc} | {seed} → {kw} | {r[0]} | {r[1]}")
# A2: города сида у NEW (журнал фильтра)
import io
_buf = io.StringIO(); _h = logging.StreamHandler(_buf)
logging.disable(logging.NOTSET); _lg = logging.getLogger(NEW.logger.name); _lg.addHandler(_h); _lg.setLevel(logging.INFO)
for _s, _c in (("доставка цветов абу даби", "ae"), ("купить квартиру в дубае", "ae"), ("доставка цветов в бишкеке", "kg")):
    _buf.truncate(0); _buf.seek(0)
    NEW.filter_geo_garbage({"keywords": ["тест"], "anchors": []}, _s, _c)
    print("A2", _s, "→", [l[:150] for l in _buf.getvalue().splitlines() if "seed_cit" in l or "формы города" in l or "составного" in l])
_lg.removeHandler(_h); logging.disable(logging.WARNING)
con = sqlite3.connect(f"file:{NEW.GEO_SQLITE_PATH}?mode=ro&immutable=1", uri=True)
names = ["абу даби", "абу-даби", "санкт петербург", "санкт-петербург", "усть-каменогорск", "усть каменогорск",
         "нью йорк", "нью-йорк", "рас-эль-хайма", "рас эль хайма", "улан-удэ", "улан удэ", "даб", "даби"]
print("B) база:")
for n in names:
    rows = con.execute("SELECT 'name', p.gid, p.cc, p.pop, p.fclass FROM name x JOIN place p ON p.gid=x.gid WHERE x.key=? "
                       "UNION ALL SELECT 'infl', p.gid, p.cc, p.pop, p.fclass FROM name_infl x JOIN place p ON p.gid=x.gid "
                       "WHERE x.key=? ORDER BY 4 DESC LIMIT 2", (n, n)).fetchall()
    print(f"   {n}: {rows}")
# C) регрессия
db = sqlite3.connect("file:/var/data/cabinet.sqlite?mode=ro", uri=True, timeout=30); db.row_factory = sqlite3.Row
def load(uid, rid, op):
    o = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = ? ORDER BY id DESC", (rid, op)).fetchone()
    if not o:
        return None
    with gzip.open(os.path.join("/var/data/runs", str(uid), rid, o["file"]), "rt", encoding="utf-8") as fh:
        return json.load(fh)
runs = [(0, r["id"]) for r in db.execute("SELECT id FROM runs WHERE user_id = 0 AND id LIKE 'rl3-%' ORDER BY id")]
runs += [(14, r["id"]) for r in db.execute("SELECT id FROM runs WHERE user_id = 14 ORDER BY created_at DESC LIMIT 60")]
tot = collections.Counter(); secret = {}; t0 = time.time()
HARNESS = True
for uid, rid in runs:
    if time.time() - t0 > 660:
        tot["не успели"] += 1; continue
    try:
        p = load(uid, rid, "parse"); f = load(uid, rid, "filters")
    except Exception:  # noqa: BLE001
        tot["ошибка чтения"] += 1; continue
    src = p or f
    if not src:
        tot["нет файлов"] += 1; continue
    seed = src.get("seed") or (f or {}).get("seed")
    cc = (((f or {}).get("_trace") or {}).get("country") or (rid.split("-")[1] if uid == 0 else "") or "ua")[:2].lower()
    if p:
        kws = [k if isinstance(k, str) else (k or {}).get("keyword") or (k or {}).get("query") or "" for k in p.get("keywords") or []]
    else:
        kws = [k if isinstance(k, str) else (k or {}).get("keyword", "") for k in (f.get("keywords") or []) + (f.get("keywords_grey") or [])]
        kws += list(((f.get("_trace") or {}).get("blocked_keywords") or {}).keys())
    kws = [k for k in dict.fromkeys(x.strip().lower() for x in kws if x) if k]
    if not seed or not kws:
        tot["пусто"] += 1; continue
    # 23.12 (2): правка включена и выключена на ОДНОМ модуле NEW (SEED_FORMS_OFF) — так видно только её действие;
    # OLD против NEW-выкл — проверка самой обвязки (второй экземпляр модуля без патчей других модулей)
    os.environ["SEED_FORMS_OFF"] = "1"; ko, wo = run(NEW, seed, kws, cc)
    os.environ.pop("SEED_FORMS_OFF", None); kn, wn = run(NEW, seed, kws, cc)
    if HARNESS:
        kh, _ = run(OLD, seed, kws, cc)
        tot["обвязка: OLD≠NEW-выкл, ключей"] += len(kh ^ ko)
    tot["прогонов"] += 1; tot["ключей"] += len(kws)
    gained = sorted(kn - ko); lost = sorted(ko - kn)
    if gained or lost:
        tot["прогонов с разницей"] += 1; tot["NEW пропускает"] += len(gained); tot["NEW режет"] += len(lost)
        secret[f"{uid}/{rid}"] = {"seed": seed, "cc": cc, "gained": [(k, wo.get(k)) for k in gained[:80]],
                                  "lost": [(k, wn.get(k)) for k in lost[:80]]}
        print(f"   {uid}/{rid[:14]} {cc}: NEW пропускает {len(gained)}, NEW режет {len(lost)}")
print(f"C) {dict(tot)}; {time.time() - t0:.0f} c")
payload = gzip.compress(json.dumps({"A": "gsfc", **secret}, ensure_ascii=False).encode("utf-8"), 9)
import tempfile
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=3G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W" 2>&1 | grep -v "^\s*$" | tail -1500
