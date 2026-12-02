#!/usr/bin/env bash
# HTTPS для api.fgstools.io: проверка DNS → сертификат Let's Encrypt (certbot, nginx) → проверка.
# Сертификат продлевается сам (systemd-таймер certbot). Доступ по IP на 80 порту остаётся для тестов.
# Запуск: Actions → Server task → ops/https_setup.sh (на VPS от root).
set -euo pipefail
DOMAIN=api.fgstools.io
log() { echo "[$(date -u '+%T')] $*"; }

MY_IP=$(curl -4 -fs https://api.ipify.org || hostname -I | awk '{print $1}')
log "IP сервера: $MY_IP"
DNS_IP=$(getent ahostsv4 $DOMAIN | awk '{print $1; exit}' || true)
log "$DOMAIN в DNS: ${DNS_IP:-не найден}"
if [ "$DNS_IP" != "$MY_IP" ]; then
  echo "DNS ещё не указывает на этот сервер — сертификат выпускать рано"; exit 1
fi

log "certbot"
command -v certbot >/dev/null || apt-get install -y -q certbot python3-certbot-nginx

# отдельный server-блок под домен (тот же прокси, что и для IP)
cat > /etc/nginx/sites-available/fgs-api <<EOF
server {
    listen 80;
    listen [::]:80;
    server_name $DOMAIN;

    client_max_body_size 50m;

    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_http_version 1.1;
        proxy_set_header Host \$host;
        proxy_set_header X-Real-IP \$remote_addr;
        proxy_set_header X-Forwarded-For \$proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto \$scheme;
        proxy_read_timeout 900s;
        proxy_send_timeout 900s;
        proxy_buffering off;
    }
}
EOF
ln -sf /etc/nginx/sites-available/fgs-api /etc/nginx/sites-enabled/fgs-api
nginx -t && systemctl reload nginx

log "сертификат"
certbot --nginx -d $DOMAIN --non-interactive --agree-tos --register-unsafely-without-email --redirect
nginx -t && systemctl reload nginx
certbot certificates 2>/dev/null | grep -E "Domains|Expiry"
systemctl is-active certbot.timer && echo "автопродление: включено"
certbot renew --dry-run -q && echo "тест продления: OK"

log "проверка"
curl -fsS -o /dev/null -w "https://$DOMAIN/ → HTTP %{http_code}, TLS %{ssl_verify_result} (0 = сертификат валиден)\n" https://$DOMAIN/
curl -s -o /dev/null -w "http://$DOMAIN/ → HTTP %{http_code} (ожидается 301 на https)\n" http://$DOMAIN/
curl -sS https://$DOMAIN/access/health | head -c 300; echo
