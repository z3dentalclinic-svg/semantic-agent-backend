#!/usr/bin/env bash
# Снимает раздачу бэкапа (ops/backup_serve.sh): удаляет файл и правило nginx. Сам бэкап в /opt/fgs/backup не трогает.
set -euo pipefail
systemctl stop fgs-dl-expire.timer 2>/dev/null || true
rm -rf /var/www/fgs-dl /etc/nginx/fgs-dl.htpasswd
[ -f /etc/nginx/snippets/fgs-dl.conf ] && : > /etc/nginx/snippets/fgs-dl.conf
nginx -t && systemctl reload nginx
echo "раздача снята; бэкап на месте: $(ls -d /opt/fgs/backup/render-20* | tail -1)"
