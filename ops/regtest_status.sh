#!/usr/bin/env bash
# Ход серверного регресс-прогона: служба, сколько готово, последние задания, ошибки шагов.
# Печатает только id заданий, коды и время — без сидов и ключей (журнал Actions публичный).
# Запуск: Actions → Server task → ops/regtest_status.sh (на VPS от root).
set -uo pipefail
TAG=rs5
OUT=/var/data/regtest/$TAG
echo "служба:  $(systemctl is-active regtest-$TAG 2>/dev/null || true)"
echo "сервер:  DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED 2>/dev/null), сервис $(systemctl is-active fgs-backend) с $(systemctl show fgs-backend -p ActiveEnterTimestamp --value)"
echo "память:  свободно $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
[ -d "$OUT" ] || { echo "папки прогона нет"; exit 0; }
/usr/bin/python3 - "$OUT" <<'PY'
import json, os, sys, time
out = sys.argv[1]
try:
    st = json.load(open(os.path.join(out, "status.json"), encoding="utf-8"))
except Exception as e:
    st = {"error": str(e)}
keep = ("build", "state", "started", "finished", "total", "done", "current", "cur_start", "last", "deployed", "deploy_changes")
print("статус:  " + json.dumps({k: st[k] for k in keep if k in st}, ensure_ascii=False))
recs = []
_l3err = [n for n in os.listdir(out) if n.endswith(".l3err.json")]
if _l3err:
    print("L3 сломан (задания повторятся при перезапуске): " + ", ".join(sorted(n[:-11] for n in _l3err)))
for n in sorted(os.listdir(out)):
    if n.endswith(".json") and n not in ("status.json", "jobs.json") and not n.endswith(".l3err.json"):
        try:
            recs.append(json.load(open(os.path.join(out, n), encoding="utf-8")))
        except Exception:
            pass
bad, mods_bad, retried, big, typos, dur = [], [], 0, [], 0, 0
for r in recs:
    dur += (r.get("t1", 0) - r.get("t0", 0))
    for k, s in r.get("steps", {}).items():
        if s.get("retried"):
            retried += 1
        if s.get("status") != 200:
            bad.append(f"{r['id']} {k}:{s.get('status')} {str(s.get('err') or '')[:110]}")
        if s.get("size", 0) > 40 * 1024 * 1024:
            big.append(f"{r['id']} {k} {s['size'] // (1024 * 1024)} МБ")
    for k, m in (r.get("mods") or {}).items():
        if m.get("status") != 200:
            mods_bad.append(f"{r['id']} {k}:{m.get('status')} {str(m.get('err') or '')[:110]}")
    if r.get("typo"):
        typos += 1
print(f"готово:  {len(recs)} заданий, в среднем {int(dur / max(1, len(recs)))} с; повторов запроса: {retried}; правок опечатки сида: {typos}")
print(f"ошибки шагов: {len(bad)}")
for x in bad[:40]:
    print("  " + x)
print(f"ошибки модулей: {len(mods_bad)}")
for x in mods_bad[:40]:
    print("  " + x)
if big:
    print("ответы больше 40 МБ (кабинет их не сохранил): " + "; ".join(big))
PY
echo "== последние задания"
tail -n 15 "$OUT/progress.log" 2>/dev/null
echo "== вывод раннера"
tail -n 5 "$OUT/runner.out" 2>/dev/null
