#!/usr/bin/env bash
# Проверка правок 23.12 после выкладки: 1) живой light-search «сто дубай» (ОАЭ) — сид не должен меняться (спеллер sp_0.2);
# 2) инфикс-парсер на проблемных сидах (мои фразы): старое поведение (INFIX_GEO_TAIL_OFF=1, INFIX_ECHO_OFF=1) и новое —
# подряд, на одних и тех же подсказках Google; что пропало и что появилось. Открыто — числа, ключи — зашифрованы. Бесплатно.
set -uo pipefail
W=$(mktemp -d /tmp/iab-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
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
import asyncio, gzip, json, logging, os, re, subprocess, sys, tempfile, time, urllib.parse, urllib.request
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
W = sys.argv[1]
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
q = urllib.parse.urlencode({"seed": "сто дубай", "country": "ae", "language": "ru", "operator": "купить", "filters": "none", "parallel": 5})
req = urllib.request.Request("http://127.0.0.1:8000/api/light-search?" + q, headers={"Authorization": "Bearer " + KEY,
                             "X-Run": "probe-spell", "User-Agent": "fgs-probe"})
d = json.loads(urllib.request.urlopen(req, timeout=900).read().decode())
print("1) light-search «сто дубай»: seed =", d.get("seed"), "| original_seed =", d.get("original_seed"), "| corrections =", d.get("corrections"),
      "| ключей", d.get("count"), "| инфикс", d.get("infix_count"))
from parser.infix_parser import InfixParser
SEEDS = [("ремонт авто в дубае", "ae"), ("кузовной ремонт дубай", "ae"), ("покраска авто дубай", "ae"), ("ремонт bmw дубай", "ae"),
         ("доставка цветов в киеве", "ua"), ("ремонт телефонов в минске", "by")]
PREPS = {"в", "во", "на", "для", "с", "со", "от", "под", "из", "без", "по", "за", "при", "до", "над", "через", "про", "об", "о", "к", "ко", "у"}
def echo_like(k, seed):
    sw = seed.split(); t = k.split()
    for i in range(len(t) - 2):
        for j in range(len(sw) - 1):
            if t[i] == sw[j] and len(t[i + 1]) == 1 and t[i + 2] == sw[j + 1]:
                return True
    return False
async def run(seed, cc, old, front="lemma"):
    for v in ("INFIX_GEO_TAIL_OFF", "INFIX_ECHO_OFF"):
        if old:
            os.environ[v] = "1"
        else:
            os.environ.pop(v, None)
    os.environ["INFIX_GEO_FRONT"] = front   # 24.12: форма гео в начале — lemma / prep
    p = InfixParser(lang="ru")
    r = await p.parse(seed=seed, country=cc, language="ru")
    return set(k.lower().strip() for k in (r.all_keywords or {}))
secret = {}
for seed, cc in SEEDS:
    t0 = time.time()
    old = asyncio.run(run(seed, cc, True)); new = asyncio.run(run(seed, cc, False, "lemma")); newp = asyncio.run(run(seed, cc, False, "prep"))
    lem = seed.split()[-1]
    try:
        from parser.infix_generator import _geo_lemma
        lem = _geo_lemma(seed.split()[-1]) or lem
    except Exception:  # noqa: BLE001
        pass
    head = lambda S: sum(1 for k in S if k.split()[:1] == [lem])
    print(f"   {seed}: ключей с городом впереди («{lem} …»): старое {head(old)}, lemma {head(new)}, prep {head(newp)} | "
          f"всего: старое {len(old)}, lemma {len(new)}, prep {len(newp)} | lemma∖prep {len(new - newp)}, prep∖lemma {len(newp - new)}")
    secret[seed + " | prep"] = {"lost": sorted(old - newp), "gained": sorted(newp - old)}
    lost, gained = sorted(old - new), sorted(new - old)
    city = seed.split()[-1]
    scr_old = sum(1 for k in old if city in k.split() and k.split().index(city) > 0 and k.split()[k.split().index(city) - 1] not in PREPS and seed.split()[-2] in PREPS)
    scr_new = sum(1 for k in new if city in k.split() and k.split().index(city) > 0 and k.split()[k.split().index(city) - 1] not in PREPS and seed.split()[-2] in PREPS)
    print(f"2) {seed} ({cc}): старое {len(old)}, новое {len(new)} | пропало {len(lost)} (эхо-вида {sum(echo_like(k, seed) for k in lost)}), "
          f"появилось {len(gained)} | эхо-вида: старое {sum(echo_like(k, seed) for k in old)} → новое {sum(echo_like(k, seed) for k in new)} | "
          f"город без своего предлога: {scr_old} → {scr_new} | {time.time() - t0:.0f} c")
    secret[seed] = {"lost": lost, "gained": gained}
payload = gzip.compress(json.dumps({"A": "iab", "B": len(secret), "lines": [], **secret}, ensure_ascii=False).encode("utf-8"), 9)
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
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=2G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W" 2>&1 | grep -v "^\[" | tail -600
