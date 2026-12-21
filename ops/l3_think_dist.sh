#!/usr/bin/env bash
# Сколько токенов L3 (Gemini) тратит на размышления на пакет — по строкам [L3-DIAG] журнала fgs-backend за всё,
# что журнал хранит. Только числа: перцентили reasoning_tokens и completion, finish_reason, обрывы по лимиту.
set -uo pipefail
SINCE="2026-11-01 00:00:00"
journalctl -u fgs-backend --since "$SINCE" --no-pager -o short-iso 2>/dev/null | grep -a "\[L3-DIAG\]" | /usr/bin/python3 -c '
import re, sys, collections
rows = []
first = last = None
for l in sys.stdin:
    m = re.search(r"prompt=(\d+) completion=(\d+) reasoning_tokens=(\d+|None) finish=(\S+) served=(\S+)", l)
    if not m:
        continue
    ts = l[:10]
    first = first or ts; last = ts
    rt = int(m.group(3)) if m.group(3) != "None" else -1
    rows.append((int(m.group(1)), int(m.group(2)), rt, m.group(4), m.group(5), ts))
print(f"пакетов L3 с DIAG: {len(rows)}, даты {first} … {last}")
print("модели:", dict(collections.Counter(r[4] for r in rows)))
print("finish:", dict(collections.Counter(r[3] for r in rows)))
def pct(xs, ps=(50, 90, 95, 99, 99.5, 99.9, 100)):
    xs = sorted(xs)
    if not xs:
        return {}
    return {p: xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))] for p in ps}
# ok = [r for r in rows if r[3].upper().endswith("STOP") and r[2] >= 0]
ok = [r for r in rows if r[3].upper().endswith("STOP") and r[2] >= 0 and r[4].startswith("gemini")]   # только Gemini (лимит 8192 — его)
print("дальше только Gemini, пакетов STOP:", len(ok))
cut = [r for r in rows if "MAX_TOKENS" in r[3].upper()]
print("STOP — размышления (reasoning_tokens), перцентили:", pct([r[2] for r in ok]))
print("STOP — размышления + ответ, перцентили:", pct([r[1] + r[2] for r in ok]))
print("STOP — ответ (completion), перцентили:", pct([r[1] for r in ok]))
for b in (4000, 6000, 8000, 10000, 12000, 16000, 24000):
    print(f"   STOP с размышлениями+ответом > {b}: {sum(1 for r in ok if r[1] + r[2] > b)}")
print("обрывы по лимиту (MAX_TOKENS):", [(r[5], r[0], r[1], r[2]) for r in cut])
by_day = collections.Counter(r[5] for r in rows)
print("пакетов по дням:", dict(sorted(by_day.items())))
'
