#!/usr/bin/env bash
# Повтор детерминированной части RU-конвейера (pre, geo без geo_exist, bpf, L0) на сохранённых входах прогона r3:
# подсказки и сид каждого задания берутся из кабинета владельца, вызывается /api/apply-filters на этом сервере.
# Каждый запуск — новая метка rp0, rp1, … (служба regtest-replay от fgs). Сравнение: ops/regtest_diff.sh.
# Список заданий (сиды) зашифрован открытым ключом сервера (ops/regtest_keygen.sh), расшифровать может только сервер.
# Запуск: Actions → Server task → ops/regtest_replay.sh (на VPS от root).
set -euo pipefail
D=/var/data/regtest
# Только эти задания (id через пробел; пусто — все 290). Решение Andrew 20.12: сначала проблемные сиды, потом один
# полный прогон на регрессии.
ONLY="am-C00 am-C02 am-C05 am-C06 am-C08 az-C00 az-C02 az-C05 az-C06 az-C08 by-C00 by-C02 by-C05 by-C06 by-C08 ee-C00 ee-C02 ee-C05 ee-C06 ee-C08 ge-C00 ge-C02 ge-C05 ge-C06 ge-C08 kg-C00 kg-C02 kg-C05 kg-C06 kg-C08 kz-C00 kz-C02 kz-C05 kz-C06 kz-C08 lt-C00 lt-C02 lt-C05 lt-C06 lt-C08 lv-C00 lv-C02 lv-C05 lv-C06 lv-C08 md-C00 md-C02 md-C05 md-C06 md-C08 ru-C00 ru-C02 ru-C05 ru-C06 ru-C08 tj-C00 tj-C02 tj-C05 tj-C06 tj-C08 tm-C00 tm-C02 tm-C05 tm-C06 tm-C08 ua-C00 ua-C02 ua-C05 ua-C06 ua-C08 uz-C00 uz-C02 uz-C05 uz-C06 uz-C08 by-C04 am-C03 ru-C03 ru-L09 kg-L05 tj-L09 am-C09 kz-C09"
# Цепочка фильтров вручную (например «all» — с geo_exist и L3, это платно); пусто — бесплатная детерминированная
# часть. С цепочкой вручную метка повтора — rlN, а не rpN (сравнение rp* её не видит).
FILTERS_OVERRIDE="pre,geo,nogeoexist,bpf,l0,l15v2"
if systemctl is-active --quiet regtest-replay; then echo "повтор уже идёт"; exit 0; fi
if systemctl is-active --quiet regtest-rs5; then echo "идёт полный прогон rs5 — повтор не запускаю"; exit 0; fi
install -d -o fgs -g fgs -m 750 "$D"
if [ ! -f "$D/jobs_all.json" ]; then
  [ -f /root/regtest/key.pem ] || { echo "нет ключа сервера"; exit 1; }
  W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
  base64 -d > "$W/k.enc" <<'B64_EOF'
kqkfTuIYNvfiOdd6qtHMwB6odS1TsKgaEoNX7vJBsNIX4ZoDw2yjBbEXrgNfTUgMJ1yNLQsOZ/WU
I/Xr54l1zFRHhnkp+xEVYe9juig3wCqw/gGwZc1PaZ3zvHVJi2+70//PLqK8LvgSCgtzNNIkG0YB
r1fxQ1oGhWImArZEoBr9vv4/up6KGJ/JahYDyK6PVVOv1HS2mx8vq0+hjBy27o7TeQGPPLUDlVeE
InoI03OFHNhf2XPSd3FXAhH/rtIMhe1wZYSxMHMlRGVPgs8S4upXagA2ccddIRAM7Ua+gjTv+dIl
RTubnKChLWBmkNUd59VY5dD81AuYtKbsXfX523YSz1aI26GZIyv0AY38Kjc3YMxK6tru6v9dCN9K
pj5rTsNTxFW+XP5UCVdzDLHH2ZAxvzpvbKDx9y/4xKGql2CgBd5xqAxwgWqXAdaq55Al153HRtSi
n/fssp4mKoDCyDuMzIhz2EfuwWf7dVLoMDa3TbXRKjK7me5+NtjNtvQP
B64_EOF
  base64 -d > "$W/j.enc" <<'B64_EOF'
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
zXVd9pMw6VsWhy3mLk2h0O1FwMvy7HRNXQ==
B64_EOF
  openssl pkeyutl -decrypt -inkey /root/regtest/key.pem -pkeyopt rsa_padding_mode:oaep -pkeyopt rsa_oaep_md:sha256 \
    -in "$W/k.enc" -out "$W/k.txt"
  openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -md sha256 -pass file:"$W/k.txt" -in "$W/j.enc" | gzip -dc > "$W/j.json"
  install -o fgs -g fgs -m 600 "$W/j.json" "$D/jobs_all.json"
fi
cat > "$D/replay.py" <<'PY_EOF'
#!/usr/bin/env python3
"""
Повтор детерминированной части RU-конвейера (rp_0.1): pre, geo без geo_exist, bpf, L0 — на сохранённых входах
полного прогона r3 (подсказки и сид каждого задания из кабинета владельца). LLM-фильтров нет, поэтому любое
расхождение между двумя повторами — от правки кода или данных, а не шум.
Запуск: replay.py <TAG>. Входы: /var/data/regtest/jobs_all.json, кабинет /var/data/cabinet.sqlite + /var/data/runs/0.
Итог: /var/data/regtest/<TAG>/<id>.json = {id, cc, seed, n_in, dec: {ключ: [V|G|T, фильтр, причина]}},
пробы: _probes.json, ход: _status.json. Ответы сервис ещё и сохраняет в кабинет (прогоны «<TAG>-<id>»).
"""
import gzip
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.request

BUILD = "rp_0.1"
TAG = sys.argv[1]
BASE_DIR = os.environ.get("REGTEST_DIR", "/var/data/regtest")
OUT = os.path.join(BASE_DIR, TAG)
KEY = os.environ["ACCESS_OWNER_KEY"].strip()
API = os.environ.get("REGTEST_BASE", "http://127.0.0.1:8000")
FILTERS = os.environ.get("REPLAY_FILTERS", "").strip() or "pre,geo,nogeoexist,bpf,l0"
RUNS = os.environ.get("REGTEST_RUNS", "/var/data/runs/0")
T_LO, T_HI = 1797233400, 1797544800  # окно браузерной части r3: 14.12 07:30 — 17.12 22:00 UTC

# Пробы: мои проверочные фразы (не данные прогонов) — международные запросы (С5), известные спорные места.
PROBES = [
    ("авиабилеты", "uz", ["авиабилеты ташкент москва", "авиабилеты в москву", "авиабилеты из москвы", "авиабилеты москва",
                          "авиабилеты в москве"]),
    ("денежные переводы", "tj", ["денежные переводы в россию", "денежные переводы из россии", "денежные переводы россия",
                                 "денежные переводы в россии"]),
    ("доставка подарков ереван", "am", ["доставка подарков ереван москва", "доставка подарков из еревана в москву",
                                       "доставка подарков ереван в москве", "доставка подарков москва",
                                       "доставка подарков yerevan", "доставка подарков из армении в россию"]),
    ("маршрутка кишинев одесса", "md", ["маршрутка кишинев одесса цена", "маршрутка одесса кишинев",
                                        "маршрутка кишинев киев", "маршрутка кишинев бухарест",
                                        "маршрутка на одессу из кишинева"]),
    ("ремонт телефонов", "ua", ["ремонт телефонов в москве", "ремонт телефонов лондон", "ремонт телефонов киев",
                                "ремонт телефонов в лондоне", "ремонт телефонов в лондон"]),
    ("услуги юриста", "ua", ["услуги юриста лондон", "услуги юриста в лондоне", "услуги юриста лондон бридж",
                             "услуги юриста киев"]),
    ("грузоперевозки украина германия", "ua", ["грузоперевозки киев гамбург", "грузоперевозки харьков мюнхен",
                                               "грузоперевозки украина германия цена", "грузоперевозки германия",
                                               "грузоперевозки польша", "грузоперевозки в германию"]),
    ("билеты киев варшава", "ua", ["билеты киев варшава поезд", "билеты варшава киев", "билеты киев краков"]),
    ("прокат машин", "lt", ["прокат машин в германии", "прокат машин в турции", "прокат машин вильнюс",
                            "прокат машин в германию"]),
    ("купить смартфон", "kz", ["купить смартфон в украине", "купить смартфон в алматы", "купить смартфон из америки",
                               "купить смартфон в америке"]),
    ("ремонт стиральных машин", "ee", ["ремонт стиральных машин оболонь", "ремонт стиральных машин на троещине",
                                       "ремонт стиральных машин таллин", "ремонт стиральных машин мустамяэ",
                                       "ремонт стиральных машин семей"]),
    ("санаторий в габале", "az", ["санаторий с детьми в россии", "санаторий в габале из москвы",
                                  "санаторий в габале для россиян"]),
    ("аренда квартиры в арабкире", "am", ["аренда квартиры в арабкире ереван", "аренда квартиры ереван арабкир",
                                         "аренда квартиры в арабкире москва"]),
    ("доставка подарков москва", "ru", ["доставка подарков москва южное бутово", "доставка подарков москва северное бутово",
                                        "доставка подарков москва внуково", "доставка подарков в россию",
                                        "доставка подарков москва химки"]),
    ("доставка подарков минск", "by", ["доставка подарков по минскому району", "доставка подарков минский район",
                                       "доставка подарков минская область"]),
]


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def kt(k):
    if isinstance(k, str):
        return k
    if isinstance(k, dict):
        return k.get("keyword") or k.get("query") or ""
    return ""


def reason_str(r):
    if r is None:
        return ""
    if isinstance(r, str):
        return r
    if isinstance(r, dict) and r.get("reason") is not None:
        return reason_str(r["reason"])
    try:
        return json.dumps(r, ensure_ascii=False)
    except Exception:  # noqa: BLE001
        return str(r)


def call_filters(kws, seed, cc, run_id):
    body = json.dumps({"keywords": kws, "seed": seed, "country": cc, "language": "ru", "filters": FILTERS},
                      ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(API + "/api/apply-filters", data=body, method="POST", headers={
        "Authorization": "Bearer " + KEY, "Content-Type": "application/json", "X-Run": run_id,
        "User-Agent": "fgs-replay/" + BUILD})
    for attempt in (1, 2, 3):
        try:
            with urllib.request.urlopen(req, timeout=600) as r:
                return r.status, json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (502, 503, 504) and attempt < 3:
                time.sleep(30)
                continue
            return e.code, None
        except Exception:  # noqa: BLE001
            if attempt < 3:
                time.sleep(30)
                continue
            return 0, None
    return 0, None


def decisions(d):
    dec = {}
    for k in d.get("anchors") or []:
        dec[kt(k)] = ["T", "", ""]
    for k in d.get("keywords") or []:
        dec[kt(k)] = ["V", "", ""]
    for k in d.get("keywords_grey") or []:
        dec[kt(k)] = ["G", "", ""]
    bl = (d.get("_trace") or {}).get("blocked_keywords") or {}
    for kw, b in bl.items():
        e = dec.get(kw) or ["T", "", ""]
        e[1] = str((b or {}).get("blocked_by") or "")
        e[2] = reason_str((b or {}).get("reason"))[:240]
        dec[kw] = e
    dec.pop("", None)
    return dec


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


def main():
    os.makedirs(OUT, exist_ok=True)
    jobs = [j for j in json.load(open(os.path.join(BASE_DIR, "jobs_all.json"), encoding="utf-8")) if not j.get("relevant")]
    _only = set(os.environ.get("REPLAY_ONLY", "").split())
    if _only:   # только проблемные сиды (решение Andrew 20.12)
        jobs = [j for j in jobs if j["id"] in _only]
    db = sqlite3.connect("file:" + os.environ.get("REGTEST_CABINET", "/var/data/cabinet.sqlite") + "?mode=ro", uri=True, timeout=30)

    def op_path(rid, op):
        r = db.execute("SELECT file FROM run_ops WHERE run_id = ? AND op = ? ORDER BY id DESC LIMIT 1", (rid, op)).fetchone()
        return os.path.join(RUNS, rid, r[0]) if r else None

    def find_inputs(job):
        cands = ["rs3-" + job["id"]] + [r[0] for r in db.execute(
            "SELECT id FROM runs WHERE user_id = 0 AND seed = ? AND created_at BETWEEN ? AND ? ORDER BY created_at DESC",
            (job["seed"], T_LO, T_HI))]
        for rid in cands:
            pp, fp = op_path(rid, "parse"), op_path(rid, "filters")
            if pp and fp and os.path.exists(pp) and os.path.exists(fp):
                with gzip.open(pp, "rt", encoding="utf-8") as f:
                    ls = json.load(f)
                with gzip.open(fp, "rt", encoding="utf-8") as f:
                    fl = json.load(f)
                kws = [x for x in (kt(k) for k in (ls.get("keywords") or [])) if x]
                return rid, kws, (fl.get("seed") or job["seed"])
        return None, None, None

    status = {"build": BUILD, "tag": TAG, "filters": FILTERS, "started": now_iso(), "total": len(jobs), "done": 0,
              "errors": [], "missing": [], "state": "running"}
    try:
        status["deployed"] = open(os.environ.get("REGTEST_DEPLOYED_FILE", "/opt/fgs/DEPLOYED"), encoding="utf-8").read().strip()[:12]
    except OSError:
        status["deployed"] = ""
    t0 = time.time()
    for job in jobs:
        path = os.path.join(OUT, job["id"] + ".json")
        if os.path.exists(path):
            status["done"] += 1
            continue
        rid, kws, seed = find_inputs(job)
        if not kws:
            status["missing"].append(job["id"])
            status["done"] += 1
            continue
        st, d = call_filters(kws, seed, job["cc"], (TAG + "-" + job["id"])[:40])
        if st != 200 or not isinstance(d, dict):
            status["errors"].append(f"{job['id']}:{st}")
        else:
            _rec = {"id": job["id"], "cc": job["cc"], "seed": seed, "src": rid, "n_in": len(kws),
                    "dec": decisions(d)}
            if os.environ.get("REPLAY_FILTERS", "").strip():   # цепочка вручную: метки С5 и счётчики geo_exist
                _rec["c5"] = sorted(d.get("_c5_intl_keywords") or [])
                _rec["geo_exist_stats"] = {k: v for k, v in (d.get("geo_exist_stats") or {}).items()
                                           if k in ("checked", "trash", "c5_skipped", "skipped", "reason", "cost_usd")}
                _rec["l3_stats"] = {k: v for k, v in (d.get("l3_stats") or {}).items()
                                    if k in ("input_grey", "l3_valid", "l3_trash", "cost_usd")}
            write_json(path, _rec)
        status["done"] += 1
        status["last"] = job["id"]
        write_json(os.path.join(OUT, "_status.json"), status)
    probes = []
    # для цепочки вручную (платной) пробы не гоняем — только выбранные задания
    for seed, cc, kws in (PROBES if not os.environ.get("REPLAY_FILTERS", "").strip() else []):
        st, d = call_filters(kws, seed, cc, (TAG + "-probe")[:40])
        # только мои фразы: ответ сервиса содержит и срезанные ключи прогона с тем же сидом
        _dec = decisions(d) if isinstance(d, dict) else {}
        probes.append({"seed": seed, "cc": cc, "status": st, "kws": list(kws),
                       "dec": {k: v for k, v in _dec.items() if k in set(kws)}})
    write_json(os.path.join(OUT, "_probes.json"), probes)
    status["state"] = "finished"
    status["finished"] = now_iso()
    status["secs"] = int(time.time() - t0)
    write_json(os.path.join(OUT, "_status.json"), status)


if __name__ == "__main__":
    main()
PY_EOF
chown fgs:fgs "$D/replay.py"
PREFIX=rp; [ -n "$FILTERS_OVERRIDE" ] && PREFIX=rl
N=0; while [ -e "$D/$PREFIX$N" ]; do N=$((N+1)); done
TAG="$PREFIX$N"
install -d -o fgs -g fgs -m 750 "$D/$TAG"
systemd-run --unit=regtest-replay --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p StandardOutput=append:$D/$TAG/replay.out -p StandardError=append:$D/$TAG/replay.out \
  -E REPLAY_ONLY="$ONLY" -E REPLAY_FILTERS="$FILTERS_OVERRIDE" \
  /opt/fgs/venv/bin/python -u "$D/replay.py" "$TAG"
sleep 3
echo "повтор $TAG запущен; DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED 2>/dev/null); заданий: ${ONLY:+$(echo $ONLY | wc -w) (выборка)}${ONLY:-все}"
systemctl is-active regtest-replay || true
