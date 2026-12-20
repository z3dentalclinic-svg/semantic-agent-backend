#!/usr/bin/env bash
# Остановить повтор (службу regtest-replay), например при отказе платного API. Готовые задания остаются на диске;
# продолжить можно новым повтором с ONLY= оставшиеся задания. Печатает, сколько готово и где L3/geo_exist не ответили.
set -uo pipefail
TAG="rl3"
D=/var/data/regtest/$TAG
echo "служба до: $(systemctl is-active regtest-replay 2>/dev/null)"
systemctl stop regtest-replay 2>/dev/null; sleep 2
echo "служба после: $(systemctl is-active regtest-replay 2>/dev/null)"
/usr/bin/python3 - "$D" <<'PY'
import json, os, sys
d = sys.argv[1]
ok, bad = [], []
for fn in sorted(os.listdir(d)):
    if not fn.endswith(".json") or fn.startswith("_"):
        continue
    r = json.load(open(os.path.join(d, fn), encoding="utf-8"))
    g = sum(1 for v in r["dec"].values() if v[0] == "G")
    ge = r.get("geo_exist_stats") or {}
    (bad if (g or ge.get("skipped")) else ok).append(r["id"])
print(f"готово заданий: {len(ok) + len(bad)}; с ответом L3 и geo_exist: {len(ok)}; без ответа: {len(bad)}")
print("без ответа:", " ".join(bad))
PY
