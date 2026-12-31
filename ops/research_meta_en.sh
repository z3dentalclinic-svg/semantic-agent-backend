#!/usr/bin/env bash
# Только чтение: с какими параметрами шли прежние исследовательские прогоны EN-парсеров (чтобы новые сиды прогнать так же) и сколько в них запросов.
# Печатает параметры запуска (флаги, агенты, темп), версии и числа из meta.json. Ключи, подсказки и адреса не печатаются. Ничего не шлёт и не пишет.
set -uo pipefail
cat > /tmp/research_meta.py <<'PY'
import glob, json, os
SEEDS = ("rtx-3060-price", "iphone-repair", "solicitors-london")
def nums(o, pre="", depth=0):
    out = {}
    if isinstance(o, dict) and depth < 3:
        for k, v in o.items():
            if isinstance(v, bool): continue
            if isinstance(v, (int, float)): out[pre + str(k)] = round(v, 1) if isinstance(v, float) else v
            elif isinstance(v, dict): out.update(nums(v, pre + str(k) + ".", depth + 1))
    return out
for p in ("suffix", "prefix", "infix", "missed"):
    base = f"/var/data/{p}_en_runs"
    for slug in SEEDS:
        runs = sorted(d for d in glob.glob(os.path.join(base, f"*-{slug}")) if os.path.isfile(os.path.join(d, "meta.json")))
        if not runs:
            print(f"== {p} / {slug}: прогонов нет"); continue
        d = runs[-1]
        try: m = json.load(open(os.path.join(d, "meta.json"), encoding="utf-8"))
        except Exception as e:
            print(f"== {p} / {slug}: meta не прочиталась {type(e).__name__}"); continue
        par = dict(m.get("params") or {})
        for k in list(par):
            if isinstance(par[k], (list, dict)) and len(json.dumps(par[k])) > 400: par[k] = f"<{type(par[k]).__name__} {len(par[k])}>"
        print(f"== {p} / {slug}: прогонов {len(runs)}, последний {os.path.basename(d)[:15]}; статус {m.get('status')}; начат {m.get('started_at')}, кончен {m.get('finished_at')}")
        print("   параметры:", json.dumps(par, ensure_ascii=False))
        print("   версии:", json.dumps(m.get("builds") or {}, ensure_ascii=False))
        rest = {k: v for k, v in m.items() if k not in ("params", "builds")}
        print("   числа:", json.dumps(nums(rest), ensure_ascii=False)[:900])
        print("   файлы:", {f: os.path.getsize(os.path.join(d, f)) for f in sorted(os.listdir(d))[:12]})
PY
chmod 644 /tmp/research_meta.py
systemd-run --quiet --wait --pipe --collect -p User=fgs /opt/fgs/venv/bin/python /tmp/research_meta.py
rm -f /tmp/research_meta.py
echo "место на диске /var/data: $(df -h /var/data | awk 'NR==2{print $4" свободно из "$2}')"
exit 0
