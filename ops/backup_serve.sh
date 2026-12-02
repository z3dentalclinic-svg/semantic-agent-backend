#!/usr/bin/env bash
# Разовая раздача последнего бэкапа Render для скачивания на компьютер владельца:
#   https://api.fgstools.io/backup/render-backup-<дата>.tar.gz — закрыто паролем (HTTP Basic, пользователь andrew).
# В репозитории — только отпечаток пароля (SHA-512 crypt), сам пароль передан владельцу в чате.
# Раздача снимается сама через 24 часа (или сразу — ops/backup_unserve.sh). Бэкап в /opt/fgs/backup не трогается.
set -euo pipefail
PASS_HASH='$6$P50sdMvdkjlwiDI.$3dLdn7XlUFTBp6hZtk3YWmKdKY/CwrZooKkIyzIVT4OTsF0CxEbOiv4jkY7gsyW6hqoa.UF0MY0hkSWKDark1/'
BK=$(ls -d /opt/fgs/backup/render-20* | sort | tail -1)
NAME="render-backup-$(basename "$BK" | sed 's/^render-//').tar.gz"
DL_DIR=/var/www/fgs-dl
SNIPPET=/etc/nginx/snippets/fgs-dl.conf
HTPASSWD=/etc/nginx/fgs-dl.htpasswd
SITE=/etc/nginx/sites-available/fgs-api

if [ -f "$DL_DIR/$NAME" ] && gzip -t "$DL_DIR/$NAME" 2>/dev/null; then
  echo "архив уже собран и цел: $DL_DIR/$NAME — не пересобираю"
else
  rm -rf "$DL_DIR"; mkdir -p "$DL_DIR"
  echo "архивирую $BK ($(du -sh "$BK" | cut -f1)) → $NAME"
  tar -C /opt/fgs/backup -cf - "$(basename "$BK")" | gzip -1 > "$DL_DIR/$NAME"
  gzip -t "$DL_DIR/$NAME" && echo "архив цел (gzip -t)"
fi
SIZE=$(stat -c %s "$DL_DIR/$NAME")
SHA=$(sha256sum "$DL_DIR/$NAME" | cut -d' ' -f1)
chown -R root:www-data "$DL_DIR"; chmod 750 "$DL_DIR"; chmod 640 "$DL_DIR/$NAME"

printf 'andrew:%s\n' "$PASS_HASH" > "$HTPASSWD"
chown root:www-data "$HTPASSWD"; chmod 640 "$HTPASSWD"
cat > "$SNIPPET" <<CONF
# раздача бэкапа (ops/backup_serve.sh); снимается ops/backup_unserve.sh или через 24 ч
location /backup/ {
    alias $DL_DIR/;
    autoindex off;
    auth_basic "FGS backup";
    auth_basic_user_file $HTPASSWD;
    default_type application/octet-stream;
    # без "always": иначе пометка «скачать» попадает и на ответ 401, и браузер не показывает окно пароля
    add_header Content-Disposition "attachment";
}
CONF
if ! grep -q "include $SNIPPET;" "$SITE"; then
  [ "$(grep -c 'location / {' "$SITE")" = 1 ] || { echo "неожиданная структура $SITE"; exit 1; }
  sed -i "s#^\(\s*\)location / {#\1include $SNIPPET;\n\n\1location / {#" "$SITE"
fi
nginx -t && systemctl reload nginx

# автоснятие через 24 часа
systemctl stop fgs-dl-expire.timer 2>/dev/null || true
systemctl reset-failed fgs-dl-expire.timer fgs-dl-expire.service 2>/dev/null || true
systemd-run --quiet --unit=fgs-dl-expire --on-active=24h /bin/bash -c "rm -rf $DL_DIR $HTPASSWD; : > $SNIPPET; nginx -t && systemctl reload nginx"

URL="https://api.fgstools.io/backup/$NAME"
echo "проверка без пароля: HTTP $(curl -s -o /dev/null -w '%{http_code}' "$URL") (ожидается 401)"
echo "заголовки ответа 401 (не должно быть Content-Disposition, иначе браузер не спросит пароль):"
curl -sI "$URL" | grep -iE '^HTTP|www-authenticate|content-disposition|content-type'
echo "журнал nginx по /backup/ (последние запросы):"
grep ' /backup/' /var/log/nginx/access.log | tail -5 | awk '{print $1, $4, $6, $7, $9, $10}' || true
echo "ссылка: $URL"
echo "размер: $SIZE байт ($((SIZE / 1048576)) МБ)"
echo "sha256: $SHA"
echo "раздача снимется: $(systemctl show fgs-dl-expire.timer -p NextElapseUSecRealtime --value 2>/dev/null || echo 'через 24 ч')"
