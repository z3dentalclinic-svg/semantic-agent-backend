#!/usr/bin/env bash
# Только чтение: на каком этапе исследование новых сидов (parser/research_new_en.py) — идущий прогон, готовые сиды, фильтры. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-research-new → ops/research_new_en_status.sh
set -uo pipefail
OUT=/opt/fgs/prefilter_en/out/research-new
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
echo "сейчас $(date -u +'%F %T') UTC; скрипт исследования: $(systemctl is-active fgs-research-new 2>/dev/null || true); сервис: $(systemctl is-active fgs-backend || true), в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ; нагрузка $(cut -d' ' -f1-3 /proc/loadavg)"
# 01.01: память подробно — после большого прогона сервис держит больше 5 ГБ, фильтрам не хватает свободной
echo "память: всего $(awk '/MemTotal/ {print int($2/1024)}' /proc/meminfo) МБ; своп всего $(awk '/SwapTotal/ {print int($2/1024)}' /proc/meminfo) МБ, свободно $(awk '/SwapFree/ {print int($2/1024)}' /proc/meminfo) МБ; предел сервиса MemoryMax=$(systemctl show -p MemoryMax --value fgs-backend 2>/dev/null), MemoryHigh=$(systemctl show -p MemoryHigh --value fgs-backend 2>/dev/null); сервис работает с $(systemctl show -p ActiveEnterTimestamp --value fgs-backend 2>/dev/null); память скрипта исследования $(systemctl show -p MemoryCurrent --value fgs-research-new 2>/dev/null | awk '{print int($1/1048576)}') МБ"
[ -f "$OUT/state.json" ] || { echo "состояния ещё нет"; exit 0; }
/opt/fgs/venv/bin/python - "$OUT/state.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1], encoding='utf-8'))
print(f"начато {d.get('started')}, обновлено {d.get('updated')}, закончено {d.get('finished')}; регион {d.get('region')}")
n = d.get('now')
if n:
    pct = f"{100.0 * (n.get('recorded') or 0) / n['planned']:.0f}%" if n.get('planned') else '—'
    print(f"СЕЙЧАС: {n.get('seed')} / {n.get('parser')}: этап {n.get('stage')}; запросов {n.get('recorded')} из {n.get('planned')} ({pct}); ключей {n.get('keywords')}; "
          f"сбоев {n.get('fails')}, 429: {n.get('answers_429')}, выведено адресов {len(n.get('dead_ips') or [])} {n.get('dead_ips') or ''}; идёт {n.get('run_elapsed_s')} с; "
          f"очередь {n.get('batch_status')}, сид {n.get('item_status')}, попытка {n.get('attempts')}")
    if n.get('last_probe'):
        print(f"   последняя проба пула: {n.get('last_probe')}")
for s in d.get('seeds') or []:
    r = (d.get('runs') or {}).get(s) or {}
    row = []
    for p in ('suffix', 'prefix', 'infix', 'missed'):
        x = r.get(p)
        if not x: row.append(f"{p}: —")
        elif x.get('ok'): row.append(f"{p}: {x.get('total_queries')} запр., {x.get('total_keywords')} сырых ключей, {x.get('minutes')} мин" + (f", попыток {len(x.get('attempts') or [])}" if len(x.get('attempts') or []) > 1 else ''))
        else: row.append(f"{p}: НЕТ ({str(x.get('why'))[:90]})")
    c = (d.get('chain') or {}).get(s) or {}
    t = (d.get('test') or {}).get(s) or {}
    tt = (f"{t.get('seconds')} с, запросов {t.get('sent_by_queue')} + повторов {t.get('retried')}, потеряно {t.get('lost')}, подсказок {t.get('suggestions')}, в пути {(t.get('in_flight') or {}).get('median')}, "
          f"с адреса до {t.get('ip_max')}, статусы {t.get('statuses')}, остановлен {t.get('aborted')}") if t.get('status') == 'done' else t.get('status', '—')
    print(f"{'ГОТОВ ' if s in (d.get('seeds_done') or []) else '      '}{s}: " + '; '.join(row) + f" | фильтры: {c.get('status', '—')} {c.get('spent', '')} | тестовый парсер: {tt}")
tot = sum((x.get('total_queries') or 0) for r in (d.get('runs') or {}).values() for x in r.values() if x.get('ok'))
print(f"всего запросов в готовых прогонах: {tot}; медленных адресов {len(d.get('slow_ips') or [])}")
for x in d.get('compare') or []:
    print('СВЕРКА ' + x)
PY
echo "== журнал =="; tail -n 14 "$OUT/bg.log" 2>/dev/null | cut -c1-230
for f in "$OUT"/test.log-*; do [ -f "$f" ] || continue; echo "== тестовый парсер: $(basename "$f") =="; tail -n 4 "$f" | cut -c1-500; done
for f in "$OUT"/chain.log-*; do [ -f "$f" ] || continue; echo "== фильтры: $(basename "$f") =="; grep -vE 'Warning|warn|Fetching|%\||^\s*$' "$f" | tail -n 14 | cut -c1-230; done
exit 0
