#!/usr/bin/env bash
# Разбор уже сохранённых ответов замера русского парсера (ops/ru_count_run.sh, запуск 52444974506):
# сколько запросов ушло, сколько подсказок они вернули всего и сколько среди них разных.
# Только чтение файлов кабинета. Новых запросов к Google нет. Сервис не трогается. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/ru_count_read.sh
set -uo pipefail
echo "до: сервис: $(systemctl is-active fgs-backend || true)"
cat > /tmp/ru_count_read.py <<'PY'
import collections, glob, gzip, json, os

dirs = sorted(d for pat in ("/var/data/runs/*/r_claude_rucount_*", "/opt/fgs/app/runs/*/r_claude_rucount_*", "/opt/fgs/*/runs/*/r_claude_rucount_*") for d in glob.glob(pat))
print(f"папок замера: {len(dirs)}", flush=True)
if not dirs:
    raise SystemExit(0)
d = dirs[-1]
files = sorted(glob.glob(os.path.join(d, "parse*.json.gz")), key=os.path.getmtime)
print(f"файлов ответов: {len(files)}", flush=True)
SETS, REQ = {}, {}
for f in files:
    r = json.load(gzip.open(f, "rt", encoding="utf-8"))
    key = next((k for k in ("suffix_trace", "prefix_trace", "infix_trace") if k in r), None)
    if not key:
        continue
    tr = r[key]; trace = tr.get("trace") or []
    name = key.split("_")[0]
    if name == "suffix":
        name = "суффикс как есть" if any(str(t.get("suffix_type", "")) == "E" for t in trace) else "суффикс без буквенного перебора"
    name = {"prefix": "префикс", "infix": "инфикс"}.get(name, name)
    sent = [t for t in trace if not str(t.get("status", "")).startswith("blocked")]
    got = [x.lower().strip() for t in sent for x in (t.get("results") or []) if isinstance(x, str)]
    uniq = set(got)
    h = collections.Counter(len(t.get("results") or []) for t in sent)
    n = len(sent) or 1
    kws = {(k.get("keyword") if isinstance(k, dict) else str(k)).lower().strip() for k in (r.get("keywords") or [])}
    SETS[name], REQ[name] = (uniq, kws), len(sent)
    print(f"== {name}: запросов {len(sent)} (счётчик парсера {tr.get('total_queries')}); подсказок вернулось всего {len(got)} (в среднем {len(got) / n:.1f} на запрос); "
          f"разных подсказок {len(uniq)}; ключей в ответе парсера {len(kws)}", flush=True)
    print(f"   запросов по числу подсказок: 0 — {h[0]}; 1–4 — {sum(v for k, v in h.items() if 1 <= k <= 4)}; 5–9 — {sum(v for k, v in h.items() if 5 <= k <= 9)}; "
          f"ровно 10 — {h[10]}; больше 10 — {sum(v for k, v in h.items() if k > 10)}", flush=True)
for title, names in (("три эндпоинта по отдельности", ("суффикс как есть", "префикс", "инфикс")), ("как в /api/light-search", ("суффикс без буквенного перебора", "префикс", "инфикс"))):
    if not all(nm in SETS for nm in names):
        continue
    u = set().union(*(SETS[nm][0] for nm in names)); k = set().union(*(SETS[nm][1] for nm in names))
    rq = sum(REQ[nm] for nm in names)
    tot = sum(len(SETS[nm][0]) for nm in names)
    print(f"ВМЕСТЕ ({title}): запросов {rq}; разных подсказок по трём парсерам {len(u)}; разных ключей в ответах парсеров {len(k)}; запросов на один разный ключ {rq / max(1, len(k)):.2f}", flush=True)
PY
systemd-run --quiet --wait --pipe --collect -p User=fgs -p RuntimeMaxSec=300 /opt/fgs/venv/bin/python -u /tmp/ru_count_read.py 2>&1 || echo "чтение завершилось с ошибкой"
rm -f /tmp/ru_count_read.py
echo "после: сервис: $(systemctl is-active fgs-backend || true)"
exit 0
