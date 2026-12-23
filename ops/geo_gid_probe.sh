#!/usr/bin/env bash
# Места по названиям (gid, страна, население, класс, имя места) + формы города сида из правленого geo_garbage (c5-wip).
# 23.12: почему при сиде «бишкек» слово «душанбе» вышло формой города сида. Бесплатно.
set -uo pipefail
SHA="${1:-ee469fcdb69b05f942a5a2c07e846890d516c494}"
NAMES="бишкек|душанбе|мкр|алматы|алма ата|ташкент|тошкент"
SEED="бишкек"; CC="kg"
W=$(mktemp -d /tmp/ggp-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
curl -fsSL "https://raw.githubusercontent.com/z3dentalclinic-svg/semantic-agent-backend/$SHA/filters/geo_garbage_filter.py" -o "$W/ggf_new.py" || exit 1
cat > "$W/p.py" <<'PY'
import importlib.util, logging, sqlite3, sys
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
W, names, seed, cc = sys.argv[1], sys.argv[2].split("|"), sys.argv[3], sys.argv[4]
spec = importlib.util.spec_from_file_location("ggf_new", f"{W}/ggf_new.py")
N = importlib.util.module_from_spec(spec); spec.loader.exec_module(N)
con = sqlite3.connect(f"file:{N.GEO_SQLITE_PATH}?mode=ro&immutable=1", uri=True)
for n in names:
    rows = con.execute("SELECT 'name', p.gid, p.cc, p.pop, p.fclass, p.fcode, p.name FROM name x JOIN place p ON p.gid=x.gid "
                       "WHERE x.key=? AND p.fclass IN ('P','A','T') UNION ALL SELECT 'infl', p.gid, p.cc, p.pop, p.fclass, "
                       "p.fcode, p.name FROM name_infl x JOIN place p ON p.gid=x.gid WHERE x.key=? AND p.fclass IN ('P','A','T') "
                       "ORDER BY 4 DESC LIMIT 6", (n, n)).fetchall()
    print(n, "→", rows)
forms, sg = N._seed_place_forms([seed], set(names), cc)
print("город сида:", sg, "| формы:", sorted(forms))
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=3G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" "$W" "$NAMES" "$SEED" "$CC" 2>&1 | grep -v "^\s*$" | tail -30
