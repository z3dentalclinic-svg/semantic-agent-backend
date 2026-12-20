"""
geo_probe_en.py — что общая гео-база проекта знает о названиях из ключей одного сида (для правила «другое место»).

Читает готовый итог прогона цепочки (out/l2-<сид>-mixed/result.jsonl.gz), спрашивает у базы все сочетания слов из
ключей и печатает по каждому найденному названию: отпечаток названия, население, страну и расстояние до места сида.
Сами ключи и названия не печатаются — только отпечатки с солью (расшифровать можно, имея тот же список ключей).
Базу только читает; сервис не трогает.

  python -m parser.geo_probe_en --result ПАПКА/result.jsonl.gz --place london
"""
import argparse
import gzip
import hashlib
import json
import math
import os
import re
import sys

_extra = os.environ.get('EN_EXTRA_SITE')
if _extra and _extra not in sys.path:
    sys.path.append(_extra)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from parser import l0_run_en as R0                                                      # noqa: E402

GEO_PROBE_EN_BUILD = "geo_probe_en_0.1"


def km(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371.0 * 2 * math.asin(min(1.0, math.sqrt(h)))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--result', required=True)
    ap.add_argument('--place', required=True)
    a = ap.parse_args(argv)
    keys = [json.loads(l)['keyword'] for l in gzip.open(a.result, 'rt', encoding='utf-8')]
    salt = hashlib.sha256(("l15|" + "\n".join(sorted(keys))).encode('utf-8')).hexdigest()
    h12 = lambda t: hashlib.sha256(f"{salt}|{t}".encode('utf-8')).hexdigest()[:12]
    cand = set()
    for k in keys:
        P = [re.sub(r"['’]s$|['’]$", '', R0._pf.plain(t)) for t in k.split()]
        for i in range(len(P)):
            for L in range(1, 4):
                if i + L <= len(P):
                    cand.add(' '.join(P[i:i + L]))
    cand.add(a.place)
    gb = R0._load('geobase', os.path.join('geo', 'geobase.py'))
    con = gb.connect()
    rows = {}
    ks = sorted(cand)
    for i in range(0, len(ks), 700):
        chunk = ks[i:i + 700]
        ph = ','.join('?' * len(chunk))
        for key, lang, flags, gid, fclass, fcode, cc, pop, lat, lon, a1, a2, city in con.execute(
                f"SELECT n.key, n.lang, n.flags, p.gid, p.fclass, p.fcode, p.cc, p.pop, p.lat, p.lon, p.a1, p.a2, p.city "
                f"FROM name n JOIN place p ON p.gid = n.gid WHERE n.key IN ({ph})", chunk):
            rows.setdefault(key, []).append((lang or '', flags or 0, gid, fclass, fcode or '', (cc or '').lower(), int(pop or 0), lat, lon, a1, a2, city))
    home = max((r for r in rows.get(a.place, []) if r[3] == 'P'), key=lambda r: r[6])
    hc = (home[7], home[8])
    dist = {}
    try:
        for key, cc, city_key, city_gid, src in con.execute("SELECT key, cc, city_key, city_gid, src FROM district WHERE city_gid = ? OR city_key = ?", (home[2], a.place)):
            dist[key] = src
    except Exception as e:  # noqa: BLE001
        print(f"#E district: {type(e).__name__}")
    srcs = {}
    for v in dist.values():
        srcs[v] = srcs.get(v, 0) + 1
    print(f"#M build={GEO_PROBE_EN_BUILD} ключей={len(keys)} сочетаний={len(cand)} найдено={len(rows)} соль16={salt[:16]}")
    print(f"#S место сида: {home[5]} {home[4]} население {home[6]} a1={home[9]} a2={home[10]} | районов в таблице district: {len(dist)} {srcs}")
    n = 0
    for key in sorted(rows):
        if key == a.place:
            continue
        best = None                                         # лучшая «строгая» запись: основное или английское название
        dmin_any, dmin_strict, near_pop = 99999, 99999, 0
        for lang, flags, gid, fclass, fcode, cc, pop, lat, lon, a1, a2, city in rows[key]:
            is_area = fclass == 'A' and fcode in ('PCLI', 'PCLD', 'PCLS', 'PCLF', 'TERR', 'ADM1')
            is_adm = fclass == 'A' and fcode.startswith(('ADM', 'PCL'))
            named = bool(flags & 48) or lang == 'en'
            d = km(hc, (lat, lon)) if lat is not None and lon is not None else 99999
            if pop >= 1000 or is_adm or fclass == 'P':
                dmin_any = min(dmin_any, d)
            strict = named and (is_area or is_adm or (fclass == 'P' and pop >= 1000))
            if strict:
                dmin_strict = min(dmin_strict, d)
                p = max(pop, 3000000) if is_area else pop
                kind = 'A' if (is_area or is_adm) else ('X' if fcode == 'PPLX' else 'P')
                if best is None or p > best[0]:
                    best = (p, cc, kind, int(d), 'S' if (a1 == home[9] and a2 == home[10]) else ('s' if a1 == home[9] and cc == home[5] else '-'))
        if best is None:
            continue
        n += 1
        print(f"G {h12(key)} {best[0]} {best[1]} {best[2]} {best[3]} {int(dmin_strict)} {int(dmin_any)} {best[4]} {'D' if key in dist else '-'} {len(key.split())}")
    print(f"#N названий с надёжной записью: {n}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
