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
    # три числа: винительный без совпадения с именительным, винительный = именительный, предложный
    ua = am = lc = 0
    for kw in kws:
        ws = kw.lower().split()
        for i in range(1, len(ws)):
            if ws[i - 1] not in g.DIRECTION_ACC_PREPS:
                continue
            ps = [p for p in g._parses(ws[i], m) if 'Geox' in str(p.tag)]
            if not ps or any('Fixd' in str(p.tag) for p in ps):
                continue
            if any(p.tag.case in ('loct', 'loc2') for p in ps):
                lc += 1
            elif any(p.tag.case == 'accs' for p in ps):
                if any(p.tag.case == 'nomn' for p in ps):
                    am += 1
                else:
                    ua += 1
    rows.append((r["id"], acc, loc, v, ua, am, lc))
print("повтор", os.path.basename(sys.argv[2]), "заданий", len(rows), "| «куда»:", sum(1 for x in rows if x[3]))
for jid, acc, loc, v, ua, am, lc in rows:
    if ua + am + lc >= 3:
        print(f"  {jid:10} вин {ua:4} вин=им {am:4} пред {lc:4} {'КУДА' if v else ''}")
PY
/opt/fgs/venv/bin/python "$W/p9.py" "$W" "$LAST" 2>&1 | tail -320
