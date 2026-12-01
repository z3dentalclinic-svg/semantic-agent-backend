#!/usr/bin/env bash
# Разворачивает данные из последнего бэкапа Render в рабочие места на сервере и сверяет контрольные суммы.
#   var_data/        → /var/data           (geo.sqlite, models, runs, access.sqlite, cabinet.sqlite)
#   fastembed_cache/ → /var/data/fastembed_cache   (MiniLM; на Render лежал в /tmp)
#   nltk_data/       → /opt/fgs/home/nltk_data      (на Render — /opt/render/nltk_data)
# Серверные настройки, которые не должны затираться деплоем (ENV_FILE), — в /opt/fgs/server.env.
# Прежнее содержимое /var/data сохраняется в /var/data.before-restore-<время>.
# Запуск: Actions → Server task → ops/restore_data.sh (на VPS от root).
set -euo pipefail

FGS_HOME=/opt/fgs
SERVICE=fgs-backend
BK=$(ls -d $FGS_HOME/backup/render-20* | sort | tail -1)   # только датированные папки
TS=$(date -u +%Y%m%d-%H%M)
log() { echo "[$(date -u '+%T')] $*"; }

log "бэкап: $BK"
[ -f "$BK/SHA256SUMS.local" ] || { echo "нет SHA256SUMS.local в бэкапе"; exit 1; }

log "серверные переменные: /opt/fgs/server.env"
cat > $FGS_HOME/server.env <<'EOF'
# Настройки сервера (не секреты). Деплой их не трогает — он пишет только /opt/fgs/.env.
FASTEMBED_CACHE_PATH=/var/data/fastembed_cache
EOF
chmod 644 $FGS_HOME/server.env
UNIT=/etc/systemd/system/$SERVICE.service
grep -q 'server.env' $UNIT || sed -i "s#^EnvironmentFile=-$FGS_HOME/.env#EnvironmentFile=-$FGS_HOME/server.env\nEnvironmentFile=-$FGS_HOME/.env#" $UNIT
grep -n EnvironmentFile $UNIT
systemctl daemon-reload

log "остановка сервиса"
systemctl stop $SERVICE

log "перенос данных"
if [ -d /var/data ]; then mv /var/data /var/data.before-restore-$TS; fi
mkdir -p /var/data
cp -a "$BK/var_data/." /var/data/
mkdir -p /var/data/fastembed_cache && cp -a "$BK/fastembed_cache/." /var/data/fastembed_cache/
rm -rf $FGS_HOME/home/nltk_data && mkdir -p $FGS_HOME/home/nltk_data && cp -a "$BK/nltk_data/." $FGS_HOME/home/nltk_data/
chown -R fgs:fgs /var/data $FGS_HOME/home
du -sh /var/data/* | sed 's#/var/data/##'

log "сверка /var/data с контрольными суммами Render"
( cd /var/data && find . -type f ! -path './fastembed_cache/*' ! -name 'access.sqlite' ! -name 'cabinet.sqlite' -print0 | sort -z | xargs -0 sha256sum
  for n in access cabinet; do echo "$(sha256sum < "$n.sqlite" | cut -d' ' -f1)  bk_$n.sqlite"; done ) | sort > /tmp/restored.sha
if diff -q <(sort "$BK/SHA256SUMS.render") /tmp/restored.sha > /dev/null; then
  echo "СОВПАДАЕТ: $(wc -l < /tmp/restored.sha) файлов в /var/data идентичны Render"
else
  echo "РАСХОЖДЕНИЕ:"; diff <(sort "$BK/SHA256SUMS.render") /tmp/restored.sha | head -30; exit 1
fi
for d in fastembed_cache:/var/data/fastembed_cache nltk_data:$FGS_HOME/home/nltk_data; do
  a="$BK/${d%%:*}"; b="${d#*:}"
  if diff <(cd "$a" && find . -type f -print0 | sort -z | xargs -0 sha256sum) <(cd "$b" && find . -type f -print0 | sort -z | xargs -0 sha256sum) > /dev/null; then
    echo "СОВПАДАЕТ: ${d%%:*} ($(find "$b" -type f | wc -l) файлов)"
  else echo "РАСХОЖДЕНИЕ: ${d%%:*}"; exit 1; fi
done
echo "размер моделей до запуска: $(du -sm /var/data/models | cut -f1) MB, MiniLM: $(du -sm /var/data/fastembed_cache | cut -f1) MB"

log "запуск сервиса"
START=$(date '+%F %T')
systemctl start $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5))
  if [ $waited -ge 300 ]; then journalctl -u $SERVICE -n 80 --no-pager; exit 1; fi
done
echo "сервис ответил через ${waited} с"
sleep 20
echo "--- журнал сервиса с момента запуска: ошибки и предупреждения ---"
journalctl -u $SERVICE --since "$START" --no-pager | grep -iE 'error|warn|fail|traceback|exception|не найден|cannot' | head -60 || echo "(нет)"
echo "размер моделей после запуска: $(du -sm /var/data/models | cut -f1) MB, MiniLM: $(du -sm /var/data/fastembed_cache | cut -f1) MB (рост = что-то докачалось)"
