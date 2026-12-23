#!/usr/bin/env bash
# Отладка geo_garbage на моих фразах (23.12, ОАЭ): сид «аренда авто дубай», ключ «аренда авто в дубае недорого»
# резался как «2+ города: ['дубае']». Печатает: что даёт поиск по базе для форм «дубай/дубае», нормализацию,
# CITY_CANONICAL_MAP и строки журнала фильтра. Бесплатно, без LLM.
set -uo pipefail
W=$(mktemp -d /tmp/ggd-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import io, logging, sys
sys.path.insert(0, "/opt/fgs/app")
buf = io.StringIO()
h = logging.StreamHandler(buf); h.setLevel(logging.INFO)
logging.getLogger().addHandler(h); logging.getLogger().setLevel(logging.INFO)
from filters import geo_garbage_filter as G
toks = {"дубай", "дубае", "дубаи", "абу", "даби", "шарджа", "шардже"}
print("поиск по базе:", G._sqlite_batch_geo_lookup(set(toks), "ae"))
print("нормализация:", {t: G._normalize_token(t) for t in sorted(toks)})
print("CITY_CANONICAL_MAP:", {t: G.CITY_CANONICAL_MAP.get(t) for t in sorted(toks)})
for seed, kws in (("аренда авто дубай", ["аренда авто в дубае недорого", "аренда авто дубай аэропорт", "аренда авто в абу даби"]),
                  ("купить квартиру в дубае", ["купить квартиру дубай марина", "купить квартиру в дубае недорого"])):
    buf.truncate(0); buf.seek(0)
    out = G.filter_geo_garbage({"keywords": list(kws), "anchors": []}, seed, "ae")
    print(f"\n== {seed}")
    print("   осталось:", out.get("keywords"))
    print("   срезано:", [(a.get("keyword"), a.get("anchor_reason") or a.get("reason")) for a in out.get("anchors") or []])
    for line in buf.getvalue().splitlines():
        if "GEO_WHITE_LIST" in line or "2+" in line or "seed" in line.lower():
            print("   лог:", line[:240])
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env -p MemoryMax=3G \
  -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | grep -v "^\s*$" | tail -80
