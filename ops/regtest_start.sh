#!/usr/bin/env bash
# Серверный регресс-прогон RU-конвейера (rs3): запускает раннер отдельной службой regtest-rs3 от fgs.
# Задания (сиды) лежат здесь только зашифрованными открытым ключом сервера (ops/regtest_keygen.sh) — расшифровать
# их может только сервер. Ответы API сохраняет кабинет (прогоны «rs3-<задание>» владельца), итоги шагов —
# /var/data/regtest/rs3/. Ход: ops/regtest_status.sh; остановка после текущего задания: ops/regtest_stop.sh.
# Повторный запуск продолжает с места остановки (готовые задания пропускаются).
# Запуск: Actions → Server task → ops/regtest_start.sh (на VPS от root).
set -euo pipefail
TAG=rs3
OUT=/var/data/regtest/$TAG
if systemctl is-active --quiet regtest-$TAG; then
  echo "прогон уже идёт"; cat "$OUT/status.json" 2>/dev/null; echo; tail -n 3 "$OUT/progress.log" 2>/dev/null; exit 0
fi
[ -f /root/regtest/key.pem ] || { echo "нет ключа сервера — сначала ops/regtest_keygen.sh"; exit 1; }
install -d -o fgs -g fgs -m 750 /var/data/regtest "$OUT"
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
base64 -d > "$WORK/k.enc" <<'B64_EOF'
O/PgpoGSMgc6b38kZHI3LpKZioOLdh1Tenjc61Mb+pV7EWPRspbPCuqhdigk3BOUORVTyAoKnaM3
O7sSR3HjLn82umwynF46OtoQgi22XGHb6wyfgolz/t2I3ZcwBCFeFwNIhnM9AXg9EQJ7HXkfTX+V
oB9Y/xHp6akAd/URvjlbspyAfgrxwIxh9XHhDIdg0z1E66lHY8TqaspJsA2akulW3YP2WxBLJ+hH
8RC6BvOora7Z3ZyaRJJeYrSlIfys2Szs7f/GCM6mq/l3+Hm7pDUcNjDIMckEtCeuKMHVwwQ2qU7g
6cfb3Yn/tPyZPUrHpsNq+xwkAnQZWPtDqNG3eXVfZM0CRCH7ItTrdoKboU/0Pso1fC3pjDMmsesn
82mDAWj4vU78hmPHYcUbutL76R1/uDMdVBvdXK6+79DXMFG54qtd0wZLdMJqawBiQEpwZt2wUyfo
Sdvd8XBqQCOVz8Y1zqhNNotRhY8loy15h34V9LZX1ACnoeDBOhXVpj+H
B64_EOF
base64 -d > "$WORK/jobs.enc" <<'B64_EOF'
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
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

BUILD = "rs_0.1"
OUT = sys.argv[1]
JOBS = json.load(open(os.path.join(OUT, "jobs.json"), encoding="utf-8"))
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
BASE = os.environ.get("REGTEST_BASE", "http://127.0.0.1:8000")
TAG = os.environ.get("REGTEST_TAG", "rs3")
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
    cl = call_retry("POST", "/api/test-clustering", {"light_search_result": fd, "model": C["CLUSTER_MODEL"]}, 15 * MIN, run_id)
    rec["steps"]["cl"] = step(cl)
    cl_data = cl["data"] if cl["status"] == 200 and cl.get("data") else None
    if job.get("mods"):
        run_mods(job, rec, seed, fd, cl_data, run_id)


def run_relevant(job, rec, run_id):
    q = ("seed=" + enc(job["seed"]) + "&country=" + job["cc"] + "&language=" + C["LANG"] + "&operator=" + enc(C["OPERATOR"])
         + "&parallel_limit=5&filters=" + enc(C["ALL_FILTERS"]) + "&l3_model=" + enc(C["L3_MODEL"]) + "&l3_effort="
         + enc(C["L3_EFFORT"]) + "&l2_pmi_valid=2.0&l2_centroid_valid=0.92&l2_centroid_trash=0.75&clustering=true"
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
  -p Environment=REGTEST_TAG=$TAG -p StandardOutput=append:$OUT/runner.out -p StandardError=append:$OUT/runner.out \
  /opt/fgs/venv/bin/python -u /var/data/regtest/runner.py "$OUT"
sleep 5
systemctl status regtest-$TAG --no-pager | head -5
echo "== начало журнала"; tail -n 3 "$OUT/progress.log" 2>/dev/null || true
tail -n 5 "$OUT/runner.out" 2>/dev/null || true
