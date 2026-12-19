#!/usr/bin/env bash
# П9: по каждому заданию последнего повтора — сколько склоняемых мест после «в/на» в винительном и в предложном
# и какой ответ «куда/где» даст правило (код ветки c5-wip). Печатаются только id заданий и числа. Только чтение.
set -euo pipefail
REF=c5-wip
APP=/opt/fgs/app
W=$(mktemp -d /tmp/p9-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
git -C "$APP" fetch --quiet origin "+refs/heads/$REF:refs/remotes/origin/$REF"
git -C "$APP" archive "refs/remotes/origin/$REF" filters/_geo_context.py | tar -x -C "$W"
LAST=$(ls -d /var/data/regtest/rp* | sort -V | tail -1)
cat > "$W/p9.py" <<'PY'
import json, os, sys, glob, collections
sys.path.insert(0, sys.argv[1] + "/filters")
import _geo_context as g
import pymorphy3
m = pymorphy3.MorphAnalyzer()
rows = []
for f in sorted(glob.glob(sys.argv[2] + "/*.json")):
    if os.path.basename(f).startswith("_"):
        continue
    r = json.load(open(f, encoding="utf-8"))
    kws = list((r.get("dec") or {}).keys())
    acc, loc = g.batch_fixd_counts(kws, m)
    v = g.batch_fixd_dir(kws, m)
    rows.append((r["id"], acc, loc, v))
print("повтор", os.path.basename(sys.argv[2]), "заданий", len(rows), "| «куда»:", sum(1 for x in rows if x[3]))
for jid, acc, loc, v in rows:
    if acc + loc >= 3:
        print(f"  {jid:10} вин {acc:4} пред {loc:4} доля {acc / max(1, acc + loc):.2f} {'КУДА' if v else ''}")
PY
/opt/fgs/venv/bin/python "$W/p9.py" "$W" "$LAST" 2>&1 | tail -320
