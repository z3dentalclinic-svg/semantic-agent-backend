#!/usr/bin/env bash
# Ход повтора: служба regtest-replay и итог последней метки rpN (только числа и id).
# Запуск: Actions → Server task → ops/regtest_replay_status.sh (на VPS от root).
set -uo pipefail
D=/var/data/regtest
echo "служба: $(systemctl is-active regtest-replay 2>/dev/null || true); DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED 2>/dev/null)"
for t in $(ls -d $D/rp* 2>/dev/null | sed 's#.*/##' | sort -V | tail -3); do
  /usr/bin/python3 - "$D/$t/_status.json" "$t" <<'PY'
import json, sys
try:
    s = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception as e:
    print(sys.argv[2], "нет статуса:", e); sys.exit(0)
print(sys.argv[2], s.get("state"), f"{s.get('done')}/{s.get('total')}", "DEPLOYED", s.get("deployed"),
      "ошибок", len(s.get("errors", [])), (s.get("errors") or [])[:10], "нет входов", s.get("missing", [])[:10],
      "секунд", s.get("secs"))
PY
done
tail -n 5 $D/$(ls -d $D/rp* 2>/dev/null | sed 's#.*/##' | sort -V | tail -1)/replay.out 2>/dev/null || true
