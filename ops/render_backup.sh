#!/usr/bin/env bash
# Полный бэкап проекта с Render на VPS (Render только читается, ничего там не меняется,
# кроме временных копий баз в /tmp Render, которые удаляются в конце).
# Запуск: Actions → Server task → ops/render_backup.sh (на VPS от root).
#
# Куда: /opt/fgs/backup/render-<дата-время>/
#   code.tar.gz          — код ровно в том виде, как он запущен на Render (без .venv и __pycache__)
#   git-mirror.bundle    — весь репозиторий GitHub со всей историей и всеми ветками
#   var_data/            — диск Render /var/data целиком (geo.sqlite, models, runs, базы)
#                          базы access/cabinet — согласованные снимки через sqlite backup API (живые, с WAL)
#   nltk_data/, fastembed_cache/ — языковые данные и MiniLM, которые на Render лежат вне /var/data
#   packages.txt         — точные версии всех пакетов Python на Render
#   runtime.txt          — версия Python, команда запуска, параметры
#   SHA256SUMS.render    — контрольные суммы, посчитанные на Render
#   SHA256SUMS.local     — те же, посчитанные здесь после копирования; должны совпасть
set -euo pipefail

RENDER_SSH="srv-d4ppl263jp1c73954mi0@ssh.virginia.render.com"
KEY=/root/.ssh/render_pull
SRC=/opt/render/project/src
PY=$SRC/.venv/bin/python
DEST=/opt/fgs/backup/render-$(date -u +%Y%m%d-%H%M)
mkdir -p "$DEST/var_data" && chmod 700 /opt/fgs/backup "$DEST"

# </dev/null везде: сам скрипт приходит на stdin (bash -s), ssh не должен его съесть
R()  { ssh -i "$KEY" -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=30 "$RENDER_SSH" "$@" </dev/null; }
log() { echo "[$(date -u '+%T')] $*"; }

log "1/7 сведения о среде Render"
R "cd $SRC && { echo python=\$($PY -V 2>&1); echo commit=\$RENDER_GIT_COMMIT; echo run_command=\$USER_RUN_COMMAND;
   echo web_concurrency=\$RENDER_WEB_CONCURRENCY; echo forwarded_allow_ips=\$FORWARDED_ALLOW_IPS; echo l3_provider=\$L3_PROVIDER; }" > "$DEST/runtime.txt"
R "$PY -c 'import importlib.metadata as m; print(\"\n\".join(sorted(f\"{d.name}=={d.version}\" for d in m.distributions())))'" > "$DEST/packages.txt"
cat "$DEST/runtime.txt"; echo "пакетов: $(wc -l < "$DEST/packages.txt")"

log "2/7 код с Render"
R "tar -C $SRC --exclude=.venv --exclude=__pycache__ -czf - ." > "$DEST/code.tar.gz"
tar -tzf "$DEST/code.tar.gz" > /dev/null && echo "архив кода цел: $(tar -tzf "$DEST/code.tar.gz" | wc -l) записей, $(du -h "$DEST/code.tar.gz" | cut -f1)"

log "3/7 полный git-репозиторий (все ветки, вся история)"
rm -rf /tmp/fgs-mirror && git clone --quiet --mirror https://github.com/z3dentalclinic-svg/semantic-agent-backend.git /tmp/fgs-mirror
git -C /tmp/fgs-mirror bundle create "$DEST/git-mirror.bundle" --all 2>/dev/null
git bundle verify "$DEST/git-mirror.bundle" > /dev/null && echo "bundle цел: $(git -C /tmp/fgs-mirror rev-list --all --count) коммитов, $(git -C /tmp/fgs-mirror branch | wc -l) веток"
rm -rf /tmp/fgs-mirror

log "4/7 согласованные снимки живых баз (sqlite backup API)"
R "$PY - <<'PYEOF'
import sqlite3, os
for n in ('access.sqlite', 'cabinet.sqlite'):
    s = sqlite3.connect('/var/data/' + n); d = sqlite3.connect('/tmp/bk_' + n)
    s.backup(d); d.close(); s.close()
    c = sqlite3.connect('/tmp/bk_' + n); print(n, c.execute('PRAGMA integrity_check').fetchone()[0],
        {t: c.execute(f'SELECT COUNT(*) FROM \"{t}\"').fetchone()[0] for (t,) in c.execute(\"SELECT name FROM sqlite_master WHERE type='table'\")}); c.close()
PYEOF"

log "5/7 контрольные суммы на Render"
R "cd /var/data && find . -type f ! -name 'access.sqlite*' ! -name 'cabinet.sqlite*' -print0 | sort -z | xargs -0 sha256sum;
   cd /tmp && sha256sum bk_access.sqlite bk_cabinet.sqlite" > "$DEST/SHA256SUMS.render"
echo "файлов в списке: $(wc -l < "$DEST/SHA256SUMS.render")"

log "6/7 копирование /var/data (geo.sqlite, models, runs), снимков баз, nltk_data, fastembed_cache"
R "tar -C /var/data --exclude='access.sqlite*' --exclude='cabinet.sqlite*' -cf - ." | tar -C "$DEST/var_data" -xf -
R "cat /tmp/bk_access.sqlite"  > "$DEST/var_data/access.sqlite"
R "cat /tmp/bk_cabinet.sqlite" > "$DEST/var_data/cabinet.sqlite"
mkdir -p "$DEST/nltk_data" "$DEST/fastembed_cache"
R "tar -C /opt/render/nltk_data -cf - ." | tar -C "$DEST/nltk_data" -xf -
R "tar -C /tmp/fastembed_cache -cf - ." | tar -C "$DEST/fastembed_cache" -xf -
R "rm -f /tmp/bk_access.sqlite /tmp/bk_cabinet.sqlite"
du -sh "$DEST"/* | sed 's#'"$DEST"'/##'

log "7/7 сверка контрольных сумм"
( cd "$DEST/var_data" && find . -type f ! -name 'access.sqlite' ! -name 'cabinet.sqlite' -print0 | sort -z | xargs -0 sha256sum
  for n in access cabinet; do echo "$(sha256sum < "$n.sqlite" | cut -d' ' -f1)  bk_$n.sqlite"; done ) > "$DEST/SHA256SUMS.local"
# сортировка здесь же — порядок find|sort зависит от локали, на Render и здесь она разная
sort -o "$DEST/SHA256SUMS.render" "$DEST/SHA256SUMS.render"; sort -o "$DEST/SHA256SUMS.local" "$DEST/SHA256SUMS.local"
if diff -q "$DEST/SHA256SUMS.render" "$DEST/SHA256SUMS.local" > /dev/null; then
  echo "СОВПАДАЕТ: все $(wc -l < "$DEST/SHA256SUMS.local") файлов идентичны оригиналу на Render"
else
  echo "РАСХОЖДЕНИЕ контрольных сумм:"; diff "$DEST/SHA256SUMS.render" "$DEST/SHA256SUMS.local" | head -40; exit 1
fi
chmod -R go-rwx "$DEST"
echo "бэкап: $DEST ($(du -sh "$DEST" | cut -f1))"
