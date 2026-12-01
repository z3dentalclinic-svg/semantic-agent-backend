#!/usr/bin/env bash
# Сравнение окружения Render и сервера там, где файлов недостаточно (только чтение, лёгкие проверки):
#   - какие прокси из PROXY_POOL / GOOGLE_PROXY_URL отвечают с Render и с сервера (по номерам, без адресов);
#   - pkg_resources (из-за него падает инициализация Natasha в main.py) на обеих сторонах;
#   - лишние/недостающие файлы fastembed_cache на сервере относительно бэкапа.
# Запуск: Actions → Server task → ops/render_compare.sh (на VPS от root).
set -uo pipefail
RENDER_SSH="srv-d4ppl263jp1c73954mi0@ssh.virginia.render.com"
KEY=/root/.ssh/render_pull
BK=$(ls -d /opt/fgs/backup/render-20* | sort | tail -1)

cat > /tmp/cmp.py <<'PY'
import json, os, urllib.request, sys
U = "https://suggestqueries.google.com/complete/search?client=chrome&hl=ru&q=%D1%80%D0%B5%D0%BC%D0%BE%D0%BD%D1%82"
pool = [p.strip() for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
t = [(f"P{i}", p) for i, p in enumerate(pool)] + [(n, os.environ[n]) for n in ("GOOGLE_PROXY_URL",) if os.environ.get(n)]
bad = []
for n, p in t:
    try:
        o = urllib.request.build_opener(urllib.request.ProxyHandler({"http": p, "https": p}))
        with o.open(urllib.request.Request(U, headers={"User-Agent": "Mozilla/5.0"}), timeout=15) as r:
            json.loads(r.read())
    except Exception as e:
        bad.append(f"{n}:{str(e)[:40]}")
print(f"proxies ok {len(t)-len(bad)}/{len(t)}; fail: {' '.join(b.split(':')[0] for b in bad) or '-'}")
print("auth-style:", sorted({('user:pass' if '@' in p else 'no-creds') for _, p in t}))
try:
    import pkg_resources; print("pkg_resources: OK")
except Exception as e:
    print("pkg_resources:", type(e).__name__, e)
PY

echo "== Render =="
ssh -i "$KEY" -o BatchMode=yes -o ConnectTimeout=20 "$RENDER_SSH" '/opt/render/project/src/.venv/bin/python -' < /tmp/cmp.py 2>&1 | grep -v client_global_hostkeys
echo "== сервер =="
systemd-run --quiet --wait --pipe --collect -p User=fgs -p EnvironmentFile=/opt/fgs/.env /opt/fgs/venv/bin/python /tmp/cmp.py
echo "== fastembed_cache: сервер против бэкапа =="
diff <(cd "$BK/fastembed_cache" && find . | sort) <(cd /var/data/fastembed_cache && find . | sort) && echo "одинаково"
rm -f /tmp/cmp.py
