#!/usr/bin/env bash
# Уменьшенная копия общей гео-базы для разработки и сверок (только публичные данные GeoNames,
# без пользовательских данных): города от 1000 жителей, районы, регионы, страны, их названия.
# Результат: /var/data/geobase_export/geobase_dev.sqlite.gz (забирает workflow «Geobase export»).
set -uo pipefail
OUT=/var/data/geobase_export/geobase_dev.sqlite
rm -f "$OUT" "$OUT.gz"
cat > /tmp/geobase_dev.py <<'PY'
import sqlite3, sys, time
t0 = time.time()
src, out = "/var/data/geobase.sqlite", sys.argv[1]
con = sqlite3.connect(out)
con.execute("PRAGMA journal_mode=OFF"); con.execute("PRAGMA synchronous=OFF")
con.execute("ATTACH DATABASE ? AS s", (src,))
con.executescript("""
CREATE TABLE place AS SELECT * FROM s.place
  WHERE (fclass='P' AND pop>=1000) OR (fclass='P' AND city IS NOT NULL)
     OR (fclass='A' AND (fcode IN ('ADM1','ADM2','ADM1H','ADM2H') OR fcode LIKE 'PCL%' OR city IS NOT NULL))
     OR (fclass='L');
CREATE INDEX place_gid ON place(gid);
CREATE TABLE name AS SELECT n.* FROM s.name n WHERE n.gid IN (SELECT gid FROM place);
CREATE INDEX name_key ON name(key, gid, lang, flags);
CREATE INDEX name_gid ON name(gid);
CREATE TABLE district AS SELECT * FROM s.district;
CREATE INDEX district_key ON district(key, cc);
CREATE TABLE country AS SELECT * FROM s.country;
CREATE TABLE admin1 AS SELECT * FROM s.admin1;
CREATE TABLE meta AS SELECT * FROM s.meta;
INSERT INTO meta VALUES('dev_subset', 'P>=1000, P/A with city, ADM1/ADM2, PCL, L');
""")
con.commit()
for t in ("place", "name", "district"):
    print(t, con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
con.execute("DETACH DATABASE s"); con.execute("VACUUM"); con.close()
print("готово за", round(time.time() - t0, 1), "с")
PY
nice -n 15 /opt/fgs/venv/bin/python /tmp/geobase_dev.py "$OUT" && gzip -1 "$OUT" && ls -la /var/data/geobase_export/ && sha256sum "$OUT.gz"
