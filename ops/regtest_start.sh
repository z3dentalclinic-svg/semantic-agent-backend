#!/usr/bin/env bash
# Серверный регресс-прогон RU-конвейера (rs5): запускает раннер отдельной службой regtest-rs5 от fgs.
# Задания (сиды) лежат здесь только зашифрованными открытым ключом сервера (ops/regtest_keygen.sh) — расшифровать
# их может только сервер. Ответы API сохраняет кабинет (прогоны «rs5-<задание>» владельца), итоги шагов —
# /var/data/regtest/rs5/. Ход: ops/regtest_status.sh; остановка после текущего задания: ops/regtest_stop.sh.
# Повторный запуск продолжает с места остановки (готовые задания пропускаются).
# Если L3 вернул ошибки на половине ключей задания и больше (например, кончились кредиты OpenAI), раннер
# останавливается сам (state=l3_errors); это задание не засчитывается и повторится при перезапуске.
# Запуск: Actions → Server task → ops/regtest_start.sh (на VPS от root).
set -euo pipefail
TAG=rs5
OUT=/var/data/regtest/$TAG
# rs_0.3 (19.12): ради экономии — только задания, где повторы фильтров показали 10+ изменённых ключей
# (91% изменений, 95% ключей, которые теперь уходят в L3), и без кластеров и модулей (на проверку фильтров
# они не влияют). Пустой ONLY — все задания; LIGHT=0 — с кластерами и модулями.
ONLY="am-C01,am-C03,am-C06,am-L00,am-L01,am-L02,am-L05,am-L06,am-L07,am-L08,az-C01,az-C03,az-C06,az-L00,az-L01,az-L02,az-L03,az-L04,az-L05,az-L06,az-L07,az-L08,az-L09,by-C01,by-C06,by-L00,by-L05,by-L06,by-L07,by-L09,ee-C01,ee-C03,ee-C06,ee-L00,ee-L01,ee-L02,ee-L03,ee-L04,ee-L05,ee-L06,ee-L07,ee-L08,ee-L09,ge-C01,ge-C03,ge-C06,ge-L00,ge-L01,ge-L03,ge-L04,ge-L05,ge-L07,kg-C01,kg-C03,kg-C06,kg-L00,kg-L02,kg-L05,kg-L08,kz-C01,kz-C03,kz-C06,kz-L00,kz-L06,kz-L08,lt-C01,lt-C03,lt-C06,lt-L00,lt-L01,lt-L02,lt-L03,lt-L04,lt-L05,lt-L06,lt-L07,lt-L08,lt-L09,lv-C01,lv-C03,lv-C06,lv-L00,lv-L01,lv-L02,lv-L03,lv-L04,lv-L05,lv-L06,lv-L07,lv-L09,md-C01,md-C03,md-C06,md-L00,md-L01,md-L02,md-L03,md-L04,md-L05,md-L07,md-L08,md-L09,ru-C01,ru-L00,ru-L03,ru-L05,ru-L08,tj-C01,tj-C03,tj-C06,tj-L00,tj-L01,tj-L02,tj-L03,tj-L05,tj-L06,tj-L09,tm-C01,tm-C03,tm-C06,tm-L00,tm-L01,tm-L02,tm-L03,tm-L04,tm-L05,tm-L08,ua-C01,ua-C06,uz-C01,uz-C03,uz-C06,uz-L00,uz-L01,uz-L02,uz-L04,uz-L05,uz-L06,uz-L07,uz-L09"
LIGHT=1
if systemctl is-active --quiet regtest-$TAG; then
  echo "прогон уже идёт"; cat "$OUT/status.json" 2>/dev/null; echo; tail -n 3 "$OUT/progress.log" 2>/dev/null; exit 0
fi
[ -f /root/regtest/key.pem ] || { echo "нет ключа сервера — сначала ops/regtest_keygen.sh"; exit 1; }
install -d -o fgs -g fgs -m 750 /var/data/regtest "$OUT"
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
base64 -d > "$WORK/k.enc" <<'B64_EOF'
flQ+5iF0/LObZ1NXxY6eBsuMtJ/T778oiA6kiaowDvlLh1yNgwjB+8QfUWlJFf6kMF/WpAkhwnna
0mtiTwk8LUeBvKw2hAzT8/m60mO9ZCZRK9aUspKckW8UImTI/c7RfAm3UjkGM5z0UtwQr+xRU96O
lU+8nWw2RkD5JQHpTInx6zIiGTs8CMSBBUtaFajLqv+715L9O4nuFDyGlO8p7QaPwEZXrUMueiDr
P9NIaiUy11fiTiYDi2mdpaCjl7pSNYaJBXKp5Z9nfHqsL3Itv6DZOrsZvgfOGwHz0IlYBjReFFbR
o4YPUaQy6GeQGanEMQPwl2yVprY/MHIPbjSrs2lX5v6tCvCIEldlNLwxAq/2oDFttD0xFc8WRyNr
zD7T7qzw6spNGUWq/0ZgHqBReIKSldPST3Hpe78ONS68uxeO2WKVddsbq5VUoy1MN8bhVR/fQMW3
w66ogt8d3sTrnD7ItBO1Ss4Ttv9CYnTp3iWcC0Q7XauB2qNUTY5X8Ik/
B64_EOF
base64 -d > "$WORK/jobs.enc" <<'B64_EOF'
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
dhQemR+8ZLggk1hYzPImaiLwxf5xf13LyQ==
B64_EOF
openssl pkeyutl -decrypt -inkey /root/regtest/key.pem -pkeyopt rsa_padding_mode:oaep -pkeyopt rsa_oaep_md:sha256 \
  -in "$WORK/k.enc" -out "$WORK/k.txt"
openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -md sha256 -pass file:"$WORK/k.txt" -in "$WORK/jobs.enc" \
  | gzip -dc > "$WORK/jobs.json"
python3 -c "import json,sys; j=json.load(open(sys.argv[1], encoding='utf-8')); print('заданий:', len(j), '| с модулями:', sum(1 for x in j if x.get('mods')), '| relevant:', sum(1 for x in j if x.get('relevant')))" "$WORK/jobs.json"
install -o fgs -g fgs -m 600 "$WORK/jobs.json" "$OUT/jobs.json"
rm -f "$OUT/STOP"
cat > /var/data/regtest/runner.py <<'PY_EOF'
#!/usr/bin/env python3
"""
Серверный регресс-прогон RU-конвейера (rs_0.1) — те же шаги и параметры, что у браузерного стенда rt_0.1:
  обычное задание: light-search (filters=none) → проверка опечатки сида → apply-filters (вся цепочка) → test-clustering
                   (+ для заданий с mods: minus-wide → intent-map → content-map → client-portrait);
  relevant-задание: relevant-search (вся цепочка + кластеризация).
Ходит в сервис напрямую (127.0.0.1:8000) с ключом владельца; каждый ответ сохраняет кабинет (хук ворот) в прогон
с id «<TAG>-<id задания>» (заголовок X-Run) — оттуда результаты забираются браузером владельца.
Здесь, в папке прогона, — только итоги шагов (коды, время, счётчики), без ключей и текстов ответов.
Остановка: файл STOP в папке прогона (после текущего задания). Повторный запуск продолжает с места остановки.
"""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BUILD = "rs_0.3"
OUT = sys.argv[1]
JOBS = json.load(open(os.path.join(OUT, "jobs.json"), encoding="utf-8"))
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
BASE = os.environ.get("REGTEST_BASE", "http://127.0.0.1:8000")
TAG = os.environ.get("REGTEST_TAG", "rs3")
# rs_0.3: подмножество заданий и режим без кластеров и модулей (экономия)
ONLY = {x for x in os.environ.get("REGTEST_ONLY", "").split(",") if x.strip()}
LIGHT = os.environ.get("REGTEST_LIGHT", "") == "1"
if ONLY:
    JOBS = [j for j in JOBS if j["id"] in ONLY]
C = {"ALL_FILTERS": "pre,geo,bpf,rel,l0,l15v2,l2,l25,l3", "L3_MODEL": "gpt-5.6-sol", "L3_EFFORT": "medium",
     "CLUSTER_MODEL": "gemini-3.1-flash-lite-preview", "OPERATOR": "купить", "LANG": "ru"}
MIN = 60


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def enc(s):
    return urllib.parse.quote(str(s), safe="")


def call(method, path, body, timeout, run_id):
    t0 = time.time()
    h = {"Authorization": "Bearer " + KEY, "User-Agent": "fgs-regtest/" + BUILD, "X-Run": run_id}
    data = None
    if body is not None:
        h["Content-Type"] = "application/json"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(BASE + path, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            status = r.status
    except urllib.error.HTTPError as e:
        raw = e.read() if hasattr(e, "read") else b""
        status = e.code
    except Exception as e:  # noqa: BLE001 — сеть, таймаут, обрыв
        return {"status": 0, "ms": int((time.time() - t0) * 1000), "data": None, "size": 0,
                "text": "FETCH " + type(e).__name__ + ": " + str(e)[:300]}
    out = {"status": status, "ms": int((time.time() - t0) * 1000), "data": None, "size": len(raw), "text": None}
    try:
        out["data"] = json.loads(raw.decode("utf-8"))
    except Exception:  # noqa: BLE001
        out["text"] = raw[:2000].decode("utf-8", "replace")
    return out


def call_retry(method, path, body, timeout, run_id):
    r = call(method, path, body, timeout, run_id)
    if r["status"] in (0, 502, 503, 504):
        time.sleep(30)
        r2 = call(method, path, body, timeout, run_id)
        r2["retried"] = {"status": r["status"], "text": r["text"]}
        r = r2
    return r


def step(r):
    s = {"status": r["status"], "ms": r["ms"], "size": r.get("size", 0)}
    if r.get("retried"):
        s["retried"] = r["retried"]["status"]
    if r.get("text"):
        s["err"] = r["text"][:300]
    elif isinstance(r.get("data"), dict) and r["status"] != 200:
        s["err"] = json.dumps(r["data"], ensure_ascii=False)[:300]
    return s


def kw_text(k):
    if isinstance(k, str):
        return k
    if isinstance(k, dict):
        return k.get("keyword") or k.get("query") or ""
    return ""


# ── проверка опечатки сида: перенос detectSeedTypo из стенда один в один ──
def _lev2(a, b):
    if abs(len(a) - len(b)) > 2:
        return 3
    prev = list(range(len(b) + 1))
    for i in range(1, len(a) + 1):
        cur = [i]
        row_min = i
        for j in range(1, len(b) + 1):
            c = 0 if a[i - 1] == b[j - 1] else 1
            v = min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + c)
            cur.append(v)
            if v < row_min:
                row_min = v
        if row_min > 2:
            return 3
        prev = cur
    return prev[len(b)]


_TOK_RE = re.compile("[^a-z\u0430-\u044f\u0451\u0456\u0457\u0454\u04910-9]")


def detect_seed_typo(seed, raw_keys):
    if not seed or not raw_keys:
        return None
    toks = {}
    for k in raw_keys:
        for w in str(k).lower().split():
            w = _TOK_RE.sub("", w)
            if len(w) >= 3:
                toks[w] = toks.get(w, 0) + 1
    total, fixes = len(raw_keys), []

    def same_family(a, b):
        return (a.startswith(b) or b.startswith(a)) and abs(len(a) - len(b)) <= 3

    for t in seed.lower().split():
        if len(t) < 4 or re.search(r"\d", t):
            continue
        own, best_w, best_single = 0, None, 0
        for w, n in toks.items():
            if same_family(w, t):
                own += n
                continue
            if n > best_single and _lev2(t, w) <= 2:
                best_single, best_w = n, w
        if not best_w:
            continue
        best_fam = sum(n for w, n in toks.items() if same_family(w, best_w))
        if best_fam >= max(8, total * 0.10) and best_fam >= 2.5 * own:
            fixes.append({"from": t, "to": best_w, "found": best_fam, "own": own})
    if not fixes:
        return None
    corrected = seed
    for f in fixes:
        corrected = re.sub(re.escape(f["from"]), f["to"], corrected, count=1, flags=re.I)
    return {"fixes": fixes, "corrected": corrected}


def counts(fd, rec):
    rec["valid"] = len(fd.get("keywords") or [])
    rec["grey"] = len(fd.get("keywords_grey") or [])
    rec["trash"] = len(fd.get("anchors") or [])
    _l3 = fd.get("l3_stats") or (fd.get("_trace") or {}).get("l3_stats") or {}
    rec["l3_error"] = int(_l3.get("l3_error") or 0)
    rec["l3_input"] = int(_l3.get("input_grey") or 0)


def l3_broken(rec):
    """L3 не отработал на половине ключей и больше — сбой не случайный (кредиты, ключ, модель)."""
    e = rec.get("l3_error") or 0
    return e > 0 and e * 2 >= max(rec.get("l3_input") or 0, 1)


def mod_info(r):
    m = {"status": r["status"], "ms": r["ms"], "size": r.get("size", 0)}
    d = r.get("data")
    if r.get("text"):
        m["err"] = r["text"][:300]
    elif isinstance(d, dict) and d.get("error"):
        m["err"] = str(d.get("error"))[:300]
    if isinstance(d, dict) and isinstance(d.get("stats"), dict):
        st = d["stats"]
        m["cost"] = st.get("total_cost", st.get("cost_usd"))
    return m


def no_none(d):
    return {k: v for k, v in d.items() if v is not None}


def run_mods(job, rec, seed, fd, cl_data, run_id):
    ap = dict(fd)
    if cl_data:
        ap["clusters"] = cl_data
    ap["_build"] = "regtest"
    valid = [x for x in (kw_text(k) for k in (fd.get("keywords") or [])) if x]
    rec["mods"] = {}
    if not valid:
        rec["mods"]["skip"] = {"status": -1, "ms": 0, "err": "no VALID"}
        return
    mw = call("POST", "/api/minus-wide", {"autopilot": ap, "selected": valid, "country": job["cc"], "language": C["LANG"]},
              10 * MIN, run_id)
    rec["mods"]["minus_wide"] = mod_info(mw)
    im = call("POST", "/api/intent-map", {"seed": fd.get("seed") or seed, "keywords": valid, "country": job["cc"],
                                          "language": C["LANG"], "city": ""}, 12 * MIN, run_id)
    rec["mods"]["intents"] = mod_info(im)
    d = im.get("data")
    if im["status"] == 200 and isinstance(d, dict) and not d.get("error"):
        cm = call("POST", "/api/content-map", no_none({"seed": d.get("seed"), "region": d.get("region") or "",
                                                       "language": d.get("language") or "", "map": d.get("map"),
                                                       "intents": d.get("intents") or []}), 10 * MIN, run_id)
        rec["mods"]["cmap"] = mod_info(cm)
        pt = call("POST", "/api/client-portrait", no_none({"seed": d.get("seed"), "region": d.get("region") or "",
                                                           "language": d.get("language") or "", "map": d.get("map")}),
                  10 * MIN, run_id)
        rec["mods"]["portrait"] = mod_info(pt)


def run_direct(job, rec, run_id):
    seed = job["seed"]
    ls = call_retry("GET", "/api/light-search?seed=" + enc(seed) + "&country=" + job["cc"] + "&language=" + C["LANG"]
                    + "&operator=" + enc(C["OPERATOR"]) + "&filters=none&parallel=5", None, 25 * MIN, run_id)
    rec["steps"]["ls"] = step(ls)
    d = ls.get("data")
    if ls["status"] != 200 or not d:
        return
    if d.get("original_seed") and d.get("seed") and d["seed"] != seed:
        seed = d["seed"]
    kws = [x for x in (kw_text(k) for k in (d.get("keywords") or [])) if x]
    rec["raw"] = len(kws)
    try:
        t = detect_seed_typo(seed, kws)
        if t:
            rec["typo"] = t
            seed = t["corrected"]
    except Exception as e:  # noqa: BLE001
        rec["typo_err"] = str(e)[:300]
    rec["seed_used"] = seed
    ls = d = None
    f = call_retry("POST", "/api/apply-filters", {"keywords": kws, "seed": seed, "country": job["cc"], "language": C["LANG"],
                                                  "filters": C["ALL_FILTERS"], "l3_model": C["L3_MODEL"],
                                                  "l3_effort": C["L3_EFFORT"], "l2_pmi_valid": 2.0,
                                                  "l2_centroid_valid": 0.92, "l2_centroid_trash": 0.75}, 25 * MIN, run_id)
    rec["steps"]["flt"] = step(f)
    fd = f.get("data")
    if f["status"] != 200 or not fd:
        return
    counts(fd, rec)
    if l3_broken(rec):   # rs_0.2: кластеры и модули на сломанном L3 не тратим — задание повторится
        return
    if LIGHT:            # rs_0.3: проверка фильтров — кластеры и модули не нужны
        return
    cl = call_retry("POST", "/api/test-clustering", {"light_search_result": fd, "model": C["CLUSTER_MODEL"]}, 15 * MIN, run_id)
    rec["steps"]["cl"] = step(cl)
    cl_data = cl["data"] if cl["status"] == 200 and cl.get("data") else None
    if job.get("mods"):
        run_mods(job, rec, seed, fd, cl_data, run_id)


def run_relevant(job, rec, run_id):
    q = ("seed=" + enc(job["seed"]) + "&country=" + job["cc"] + "&language=" + C["LANG"] + "&operator=" + enc(C["OPERATOR"])
         + "&parallel_limit=5&filters=" + enc(C["ALL_FILTERS"]) + "&l3_model=" + enc(C["L3_MODEL"]) + "&l3_effort="
         + enc(C["L3_EFFORT"]) + "&l2_pmi_valid=2.0&l2_centroid_valid=0.92&l2_centroid_trash=0.75&clustering=" + ("false" if LIGHT else "true")
         + "&cluster_model=" + enc(C["CLUSTER_MODEL"]))
    r = call_retry("GET", "/api/relevant-search?" + q, None, 40 * MIN, run_id)
    rec["steps"]["rel"] = step(r)
    if r["status"] == 200 and isinstance(r.get("data"), dict):
        counts(r["data"], rec)


def deployed():
    try:
        with open(os.environ.get("REGTEST_DEPLOYED_FILE", "/opt/fgs/DEPLOYED"), encoding="utf-8") as f:
            return f.read().strip()[:12]
    except OSError:
        return ""


def health_ok():
    try:
        with urllib.request.urlopen(BASE + "/", timeout=20) as r:
            return r.status == 200
    except Exception:  # noqa: BLE001
        return False


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


def _on_term(signum, frame):
    raise SystemExit(143)


def main():
    import signal
    signal.signal(signal.SIGTERM, _on_term)
    status = {"build": BUILD, "tag": TAG, "started": now_iso(), "total": len(JOBS), "done": 0, "current": None,
              "last": None, "state": "running"}
    stop_file = os.path.join(OUT, "STOP")
    log = open(os.path.join(OUT, "progress.log"), "a", encoding="utf-8")
    status["deployed"] = deployed()
    log.write(now_iso() + " start " + BUILD + " jobs=" + str(len(JOBS)) + " deployed=" + status["deployed"] + "\n")
    log.flush()
    try:
        for job in JOBS:
            path = os.path.join(OUT, job["id"] + ".json")
            if os.path.exists(path):
                status["done"] += 1
                continue
            if os.path.exists(stop_file):
                status["state"] = "stopped"
                break
            waited = 0
            while not health_ok():
                if waited == 0:
                    log.write(now_iso() + " api недоступен — жду\n")
                    log.flush()
                if waited >= 20 * 60:
                    break
                time.sleep(30)
                waited += 30
            if waited >= 20 * 60:
                status["state"] = "api_down"
                break
            dep = deployed()
            if dep != status["deployed"]:
                log.write(now_iso() + " ВНИМАНИЕ: на сервере сменился код " + status["deployed"] + " → " + dep + "\n")
                log.flush()
                status.setdefault("deploy_changes", []).append([job["id"], status["deployed"], dep])
                status["deployed"] = dep
            run_id = (TAG + "-" + job["id"])[:40]
            status["current"] = job["id"]
            status["cur_start"] = now_iso()
            write_json(os.path.join(OUT, "status.json"), status)
            rec = {"id": job["id"], "job": job, "run_id": run_id, "build": BUILD, "deployed": dep, "t0": time.time(),
                   "steps": {}}
            try:
                if job.get("relevant"):
                    run_relevant(job, rec, run_id)
                else:
                    run_direct(job, rec, run_id)
            except Exception as e:  # noqa: BLE001
                rec["steps"]["harness"] = {"status": -2, "ms": 0, "err": "RUNNER " + type(e).__name__ + ": " + str(e)[:300]}
            rec["t1"] = time.time()
            if l3_broken(rec):   # rs_0.2: L3 сломан — стоп; задание не засчитано, повторится при перезапуске
                write_json(os.path.join(OUT, job["id"] + ".l3err.json"), rec)
                log.write(now_iso() + " " + job["id"] + " L3 вернул ошибки на " + str(rec.get("l3_error")) + " из "
                          + str(rec.get("l3_input")) + " ключей — прогон остановлен, задание повторится при перезапуске\n")
                log.flush()
                status["state"] = "l3_errors"
                break
            write_json(path, rec)
            status["done"] += 1
            dur = int(rec["t1"] - rec["t0"])
            status["last"] = job["id"] + " " + str(dur) + "s"
            line = (time.strftime("%H:%M:%S", time.gmtime()) + " " + job["id"] + " " + str(dur) + "s "
                    + ",".join(k + ":" + str(s["status"]) for k, s in rec["steps"].items()))
            if rec.get("mods"):
                line += " mods " + ",".join(k + ":" + str(m["status"]) for k, m in rec["mods"].items())
            log.write(line + "\n")
            log.flush()
        else:
            status["state"] = "finished"
    except SystemExit:
        status["state"] = "terminated"
        raise
    finally:
        if status["state"] == "running":
            status["state"] = "crashed"
        status["current"] = None
        status["finished"] = now_iso()
        write_json(os.path.join(OUT, "status.json"), status)
        log.write(now_iso() + " " + status["state"] + " done=" + str(status["done"]) + "\n")
        log.close()


if __name__ == "__main__":
    main()
PY_EOF
chown fgs:fgs /var/data/regtest/runner.py
systemd-run --unit=regtest-$TAG --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p Environment=REGTEST_TAG=$TAG -p Environment=REGTEST_ONLY=$ONLY -p Environment=REGTEST_LIGHT=$LIGHT \
  -p StandardOutput=append:$OUT/runner.out -p StandardError=append:$OUT/runner.out \
  /opt/fgs/venv/bin/python -u /var/data/regtest/runner.py "$OUT"
sleep 5
systemctl status regtest-$TAG --no-pager | head -5
echo "== начало журнала"; tail -n 3 "$OUT/progress.log" 2>/dev/null || true
tail -n 5 "$OUT/runner.out" 2>/dev/null || true
