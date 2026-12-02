#!/usr/bin/env bash
# Финальная синхронизация данных Render → сервер перед переключением (Render только читается).
#   1) согласованные снимки живых баз access.sqlite и cabinet.sqlite (sqlite backup API);
#   2) папка runs целиком (сохранённые прогоны);
#   3) остальные файлы /var/data, если на Render они изменились после бэкапа (сверка sha256).
# Перед заменой текущие данные сервера сохраняются в /opt/fgs/backup/vps-before-final-sync-<время>.
# Запуск: Actions → Server task → ops/render_final_sync.sh (на VPS от root). Сразу после — приостановить Render.
set -euo pipefail

RENDER_SSH="srv-d4ppl263jp1c73954mi0@ssh.virginia.render.com"
KEY=/root/.ssh/render_pull
PY=/opt/render/project/src/.venv/bin/python
SERVICE=fgs-backend
TS=$(date -u +%Y%m%d-%H%M)
STAGE=/opt/fgs/backup/final-sync-$TS
SAVE=/opt/fgs/backup/vps-before-final-sync-$TS
mkdir -p "$STAGE/var_data" "$SAVE" && chmod 700 "$STAGE" "$SAVE"
# </dev/null: сам скрипт приходит на stdin (bash -s), ssh не должен его съесть
R() { ssh -i "$KEY" -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=30 "$RENDER_SSH" "$@" </dev/null 2> >(grep -v client_global_hostkeys >&2); }
log() { echo "[$(date -u '+%T')] $*"; }

log "1/5 снимки баз на Render"
R "$PY - <<'PYEOF'
import sqlite3
for n in ('access.sqlite', 'cabinet.sqlite'):
    s = sqlite3.connect('/var/data/' + n); d = sqlite3.connect('/tmp/fs_' + n)
    s.backup(d); d.close(); s.close()
    c = sqlite3.connect('/tmp/fs_' + n)
    print(n, c.execute('PRAGMA integrity_check').fetchone()[0],
          {t: c.execute(f'SELECT COUNT(*) FROM \"{t}\"').fetchone()[0] for (t,) in c.execute(\"SELECT name FROM sqlite_master WHERE type='table' ORDER BY name\")})
    c.close()
PYEOF"
R "cd /tmp && sha256sum fs_access.sqlite fs_cabinet.sqlite" | sed 's/fs_//' > "$STAGE/dbs.sha"
R "cat /tmp/fs_access.sqlite"  > "$STAGE/var_data/access.sqlite"
R "cat /tmp/fs_cabinet.sqlite" > "$STAGE/var_data/cabinet.sqlite"
R "rm -f /tmp/fs_access.sqlite /tmp/fs_cabinet.sqlite"
( cd "$STAGE/var_data" && sha256sum access.sqlite cabinet.sqlite ) | diff - "$STAGE/dbs.sha" && echo "базы скопированы без искажений"

log "2/5 папка runs"
R "tar -C /var/data -cf - runs" | tar -C "$STAGE/var_data" -xf -
R "cd /var/data && find runs -type f -print0 | sort -z | xargs -0 -r sha256sum" | sort > "$STAGE/runs.sha.render"
( cd "$STAGE/var_data" && find runs -type f -print0 | sort -z | xargs -0 -r sha256sum ) | sort > "$STAGE/runs.sha.local"
if ! diff -q "$STAGE/runs.sha.render" "$STAGE/runs.sha.local" > /dev/null; then echo "runs: РАСХОЖДЕНИЕ — останавливаюсь, сервер не тронут"; exit 1; fi
echo "runs: $(wc -l < "$STAGE/runs.sha.local") файлов, совпадают с Render"

log "3/5 прочие файлы /var/data: что изменилось на Render после бэкапа"
R "cd /var/data && find . -type f ! -path './runs/*' ! -name 'access.sqlite*' ! -name 'cabinet.sqlite*' -print0 | sort -z | xargs -0 sha256sum" | sort > "$STAGE/other.sha.render"
( cd /var/data && find . -type f ! -path './runs/*' ! -path './fastembed_cache/*' ! -name 'access.sqlite*' ! -name 'cabinet.sqlite*' -print0 | sort -z | xargs -0 sha256sum ) | sort > "$STAGE/other.sha.vps"
CHANGED=$(diff "$STAGE/other.sha.render" "$STAGE/other.sha.vps" | grep '^<' | awk '{print $3}' || true)
if [ -n "$CHANGED" ]; then
  echo "изменились на Render: $CHANGED"
  for f in $CHANGED; do mkdir -p "$STAGE/var_data/$(dirname "$f")"; R "cat '/var/data/$f'" > "$STAGE/var_data/$f"; done
else
  echo "остальные файлы совпадают с сервером (geo.sqlite, модели и т.д.) — переносить нечего"
fi

log "4/5 замена на сервере"
systemctl stop $SERVICE
cp -a /var/data/access.sqlite* /var/data/cabinet.sqlite* "$SAVE/" 2>/dev/null || true
[ -d /var/data/runs ] && cp -a /var/data/runs "$SAVE/" || true
rm -f /var/data/access.sqlite* /var/data/cabinet.sqlite*
rm -rf /var/data/runs
cp -a "$STAGE/var_data/." /var/data/
chown -R fgs:fgs /var/data
echo "прежние данные сервера сохранены в $SAVE"

log "5/5 запуск и проверка"
systemctl start $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5)); [ $waited -lt 300 ] || { journalctl -u $SERVICE -n 60 --no-pager; exit 1; }
done
echo "сервис ответил через ${waited} с"
/opt/fgs/venv/bin/python - <<'PYEOF'
import sqlite3
for n in ('access.sqlite', 'cabinet.sqlite'):
    c = sqlite3.connect(f'file:/var/data/{n}?mode=ro', uri=True)
    print(n, c.execute('PRAGMA integrity_check').fetchone()[0],
          {t: c.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0] for (t,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")})
PYEOF
echo "СИНХРОНИЗАЦИЯ ЗАВЕРШЕНА $(date -u '+%F %T') UTC — Render нужно приостановить сейчас"
