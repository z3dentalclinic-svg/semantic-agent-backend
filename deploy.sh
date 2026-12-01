#!/usr/bin/env bash
# Выкладка бэкенда на сервер.
#
# Обычно запускается из GitHub Actions (.github/workflows/deploy.yml) по SSH:
#   ssh user@host "bash -s -- <коммит>" < deploy.sh
# Вручную на сервере:
#   bash /opt/fgs/app/deploy.sh <коммит или ветка>     (без аргумента — origin/main)
#
# Что делает:
#   1) забирает из GitHub код нужного коммита;
#   2) ставит зависимости, только если изменился requirements.txt (или venv ещё нет);
#   3) перезапускает сервис и ждёт, пока он ответит на "/";
#   4) если не ответил за отведённое время — возвращает предыдущую версию.
# Журнал выкладок: /opt/fgs/deploy.log, текущая версия: /opt/fgs/DEPLOYED.

set -euo pipefail

TARGET="${1:-main}"
FGS_HOME="${FGS_HOME:-/opt/fgs}"
APP_DIR="$FGS_HOME/app"
VENV="$FGS_HOME/venv"
SERVICE="${FGS_SERVICE:-fgs-backend}"
HEALTH_URL="${FGS_HEALTH_URL:-http://127.0.0.1:8000/}"
HEALTH_TIMEOUT="${FGS_HEALTH_TIMEOUT:-300}"
LOG="$FGS_HOME/deploy.log"

log() { echo "[$(date -u '+%F %T') UTC] $*" | tee -a "$LOG"; }

cd "$APP_DIR"
PREV=$(git rev-parse HEAD)
git fetch --quiet origin '+refs/heads/*:refs/remotes/origin/*'

# Ветку берём с GitHub (origin/<имя>), коммит — как есть.
if NEW=$(git rev-parse --verify --quiet "origin/$TARGET^{commit}"); then :; else
  NEW=$(git rev-parse --verify "$TARGET^{commit}")
fi

log "deploy $PREV -> $NEW (запрошено: $TARGET)"

if git diff --quiet "$PREV" "$NEW" -- requirements.txt; then REQ_CHANGED=no; else REQ_CHANGED=yes; fi

install_requirements() {
  [ -x "$VENV/bin/python" ] || python3 -m venv "$VENV"
  "$VENV/bin/pip" install --quiet --upgrade pip
  "$VENV/bin/pip" install --quiet -r requirements.txt
}

restart_and_check() {
  sudo systemctl restart "$SERVICE"
  local waited=0
  until curl -fs -o /dev/null "$HEALTH_URL"; do
    sleep 5
    waited=$((waited + 5))
    if [ "$waited" -ge "$HEALTH_TIMEOUT" ]; then return 1; fi
  done
  log "сервис ответил через ${waited} с"
}

# Сервис работает от пользователя fgs и пишет служебные файлы в папку кода.
fix_owner() { if id fgs >/dev/null 2>&1; then chown -R fgs:fgs "$APP_DIR"; fi; }

git checkout --quiet --force --detach "$NEW"
fix_owner

if [ "$REQ_CHANGED" = yes ] || [ ! -x "$VENV/bin/python" ]; then
  log "ставлю зависимости (requirements.txt изменился или venv нет)"
  install_requirements
fi

if restart_and_check; then
  echo "$NEW" > "$FGS_HOME/DEPLOYED"
  log "OK: на сервере $NEW"
  exit 0
fi

log "ОШИБКА: $NEW не ответил за ${HEALTH_TIMEOUT} с — возвращаю $PREV"
sudo journalctl -u "$SERVICE" -n 80 --no-pager || true
git checkout --quiet --force --detach "$PREV"
fix_owner
if [ "$REQ_CHANGED" = yes ]; then install_requirements || true; fi
if restart_and_check; then
  echo "$PREV" > "$FGS_HOME/DEPLOYED"
  log "откат выполнен: на сервере снова $PREV"
else
  log "ОТКАТ ТОЖЕ НЕ ПОДНЯЛСЯ — нужна ручная проверка"
fi
exit 1
