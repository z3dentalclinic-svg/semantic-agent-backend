#!/usr/bin/env bash
# Первичная настройка сервера под бэкенд (Ubuntu 24.04). Повторный запуск безопасен:
# каждый шаг проверяет, сделан ли он уже.
# Запуск: Actions → Server task → ops/setup.sh (выполняется от root).
#
# Что ставит:
#   - системные пакеты, swap 4 ГБ, firewall (22, 80, 443);
#   - пользователя fgs, под которым работает сервис;
#   - код в /opt/fgs/app (клон публичного репозитория), Python 3.11.9 + venv в /opt/fgs/venv;
#   - /var/data — постоянные данные (geo.sqlite, access.sqlite, модели), как диск на Render;
#   - systemd-сервис fgs-backend (uvicorn на 127.0.0.1:8000) и nginx на 80 порту перед ним;
#   - SSH-ключ /root/.ssh/render_pull для однократного забора /var/data с Render.

set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

REPO_URL="https://github.com/z3dentalclinic-svg/semantic-agent-backend.git"
FGS_HOME=/opt/fgs
APP_DIR=$FGS_HOME/app
VENV=$FGS_HOME/venv
PY_VERSION=3.12.16           # фактическая версия на Render (runtime.txt Render не применял)
SERVICE=fgs-backend

step() { echo; echo "== $* =="; }

echo "SSH-пользователь деплоя: ${SUDO_USER:-root}"

step "пакеты"
apt-get update -q
apt-get install -y -q git curl nginx ufw sqlite3 build-essential ca-certificates

step "swap"
if ! swapon --show | grep -q .; then
  fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi
swapon --show

step "пользователь fgs и папки"
id fgs >/dev/null 2>&1 || useradd --system --home-dir $FGS_HOME/home --create-home --shell /usr/sbin/nologin fgs
install -d -o fgs -g fgs $FGS_HOME/home /var/data
install -d -m 755 $FGS_HOME
[ -f $FGS_HOME/.env ] || install -m 600 /dev/null $FGS_HOME/.env
# настройки сервера (не секреты), деплой их не трогает
[ -f $FGS_HOME/server.env ] || printf '%s\n' '# Настройки сервера (не секреты). Деплой их не трогает — он пишет только /opt/fgs/.env.' \
  'FASTEMBED_CACHE_PATH=/var/data/fastembed_cache' > $FGS_HOME/server.env

step "код"
if [ ! -d $APP_DIR/.git ]; then
  git clone --quiet "$REPO_URL" $APP_DIR
fi
# deploy.sh работает с репозиторием от root, а владелец файлов — fgs
git config --global --get-all safe.directory | grep -qx $APP_DIR || git config --global --add safe.directory $APP_DIR
chown -R fgs:fgs $APP_DIR
git -C $APP_DIR log --oneline -1

step "Python $PY_VERSION и зависимости"
if ! command -v uv >/dev/null; then
  curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
fi
export UV_PYTHON_INSTALL_DIR=$FGS_HOME/python   # не в /root: сервис fgs должен читать интерпретатор
if [ ! -x $VENV/bin/python ]; then
  uv python install $PY_VERSION
  uv venv --seed --python $PY_VERSION $VENV
fi
$VENV/bin/python --version
# $VENV/bin/pip install --quiet --upgrade pip   (pip не обновляем — версии фиксирует requirements.lock)
# $VENV/bin/pip install --quiet -r $APP_DIR/requirements.txt
# точные версии (requirements.lock); без lock — как раньше, по requirements.txt
if [ -f $APP_DIR/requirements.lock ]; then
  $VENV/bin/pip install --quiet --no-deps -r $APP_DIR/requirements.lock
  $VENV/bin/pip check
else
  $VENV/bin/pip install --quiet -r $APP_DIR/requirements.txt
fi
echo "зависимости стоят"

step "systemd-сервис $SERVICE"
cat > /etc/systemd/system/$SERVICE.service <<EOF
[Unit]
Description=FGS Semantic Agent backend
After=network-online.target
Wants=network-online.target

[Service]
User=fgs
Group=fgs
WorkingDirectory=$APP_DIR
Environment=HOME=$FGS_HOME/home
EnvironmentFile=-$FGS_HOME/server.env
EnvironmentFile=-$FGS_HOME/.env
ExecStart=$VENV/bin/uvicorn main:app --host 127.0.0.1 --port 8000 --timeout-keep-alive 75
Restart=always
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --quiet $SERVICE

step "nginx"
cat > /etc/nginx/sites-available/fgs <<'EOF'
server {
    listen 80 default_server;
    listen [::]:80 default_server;
    server_name _;

    client_max_body_size 50m;

    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;
        proxy_read_timeout 900s;
        proxy_send_timeout 900s;
        proxy_buffering off;
    }
}
EOF
ln -sf /etc/nginx/sites-available/fgs /etc/nginx/sites-enabled/fgs
rm -f /etc/nginx/sites-enabled/default
nginx -t
systemctl reload nginx || systemctl restart nginx

step "firewall"
ufw allow OpenSSH >/dev/null
ufw allow 80/tcp >/dev/null
ufw allow 443/tcp >/dev/null
ufw --force enable >/dev/null
ufw status

step "ключ для забора данных с Render"
if [ ! -f /root/.ssh/render_pull ]; then
  install -d -m 700 /root/.ssh
  ssh-keygen -q -t ed25519 -N '' -C "fgs-vps-render-pull" -f /root/.ssh/render_pull
fi
echo "Публичный ключ (добавить в Render → Account Settings → SSH Public Keys):"
cat /root/.ssh/render_pull.pub

step "запуск сервиса"
systemctl restart $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5))
  if [ $waited -ge 300 ]; then
    echo "сервис не ответил за 300 с"; journalctl -u $SERVICE -n 80 --no-pager; exit 1
  fi
done
echo "сервис ответил через ${waited} с"
git -C $APP_DIR rev-parse HEAD > $FGS_HOME/DEPLOYED
curl -s -o /dev/null -w "через nginx: HTTP %{http_code}\n" http://127.0.0.1/
echo; echo "== данные в /var/data =="; ls -la /var/data
