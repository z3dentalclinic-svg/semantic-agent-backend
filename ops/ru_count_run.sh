#!/usr/bin/env bash
# Реальное число запросов русского парсера на один сид (Andrew 29.12.2026, 03:54: «да»).
# Четыре обычных вызова рабочего сервиса на этом же сервере, по очереди:
#   /api/suffix-map (как есть), /api/suffix-map без буквенного перебора (так его зовёт /api/light-search),
#   /api/prefix-map, /api/infix-map.
# Код, карты, фильтры и сервис fgs-backend не меняются и не перезапускаются. Платных моделей нет;
# запросы к Google идут через прокси сервиса, как при обычном прогоне. В истории кабинета владельца
# появится отдельная запись прогона (свой X-Run, к чужим прогонам не приклеивается).
# На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/ru_count_run.sh
set -uo pipefail
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ"; }
echo "до: $(svc_state)"

cat > /tmp/ru_count.py <<'PY'
import collections, json, os, time, urllib.error, urllib.parse, urllib.request

KEY = os.environ["ACCESS_OWNER_KEY"].strip()
B = "http://127.0.0.1:8000"
SEED, COUNTRY, LANG = "установка кондиционера цена", "kz", "ru"
H = {"Authorization": f"Bearer {KEY}", "User-Agent": "fgs-ru-count", "X-Run": "r_claude_rucount_" + time.strftime("%m%d%H%M")}


def call(path, **kw):
    q = urllib.parse.urlencode({"seed": SEED, "country": COUNTRY, "language": LANG, **kw})
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(f"{B}{path}?{q}", headers=H), timeout=900) as r:
            return json.loads(r.read()), time.time() - t
    except urllib.error.HTTPError as e:
        print(f"   {path}: HTTP {e.code}", flush=True)
    except Exception as e:
        print(f"   {path}: ошибка {type(e).__name__}", flush=True)
    return None, time.time() - t


def nums(d):
    return {k: v for k, v in (d or {}).items() if isinstance(v, (int, float)) and not isinstance(v, bool)}


def by(trace, field):
    c = collections.Counter(str(t.get(field)) for t in (trace or []) if isinstance(t, dict) and field in t)
    return dict(c.most_common(12))


print(f"сид: {SEED}; страна {COUNTRY}; язык {LANG}", flush=True)
TOT = {}
for name, path, kw, key in (("суффикс как есть", "/api/suffix-map", {"debug": 1}, "suffix_trace"),
                            ("суффикс без буквенного перебора", "/api/suffix-map", {"debug": 1, "include_letters": "false"}, "suffix_trace"),
                            ("префикс", "/api/prefix-map", {"debug": 1}, "prefix_trace"),
                            ("инфикс", "/api/infix-map", {"debug": 1}, "infix_trace")):
    d, sec = call(path, **kw)
    if d is None:
        continue
    tr = d.get(key) or {}
    TOT[name] = tr.get("total_queries") or 0
    print(f"== {name}: {sec:.0f} с; {json.dumps(nums(tr), ensure_ascii=False)}", flush=True)
    trace = tr.get("trace") or []
    print(f"   строк трассы {len(trace)}; по агентам {by(trace, 'agent')}; по статусам {by(trace, 'status')}", flush=True)
    for sk in ("summary_by_type", "summary_by_group", "summary_by_gap"):
        s = tr.get(sk)
        if isinstance(s, dict):
            print(f"   {sk}: " + "; ".join(f"{k}: {json.dumps(nums(v) if isinstance(v, dict) else v, ensure_ascii=False)}" for k, v in list(s.items())[:40]), flush=True)
    st = tr.get("stage_stats")
    if st is not None:
        print(f"   stage_stats: {json.dumps(st, ensure_ascii=False)[:900]}", flush=True)
    an = tr.get("analysis")
    if isinstance(an, dict):
        print(f"   analysis (числа): {json.dumps(nums(an), ensure_ascii=False)[:500]}", flush=True)
a, b, p, i = (TOT.get(k, 0) for k in ("суффикс как есть", "суффикс без буквенного перебора", "префикс", "инфикс"))
print(f"ИТОГО запросов на сид: три эндпоинта по отдельности {a + p + i} (суффикс {a} + префикс {p} + инфикс {i}); как в /api/light-search {b + p + i} (суффикс {b} + префикс {p} + инфикс {i})", flush=True)
PY
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env -p RuntimeMaxSec=2400 \
  /opt/fgs/venv/bin/python -u /tmp/ru_count.py 2>&1 || echo "прогон завершился с ошибкой"
rm -f /tmp/ru_count.py
echo "после: $(svc_state)"
exit 0
