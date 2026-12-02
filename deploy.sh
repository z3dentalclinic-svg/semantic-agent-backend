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
#   2) ставит зависимости из requirements.lock, только если изменился он или requirements.txt (или venv ещё нет);
#   3) перезапускает сервис и ждёт, пока он ответит на "/";
#   4) если упал при запуске (сразу) или не ответил за отведённое время — возвращает предыдущую версию.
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

# if git diff --quiet "$PREV" "$NEW" -- requirements.txt; then REQ_CHANGED=no; else REQ_CHANGED=yes; fi
# Зависимости сервера — requirements.lock (точные версии); requirements.txt остаётся для Render.
TXT_CHANGED=yes; git diff --quiet "$PREV" "$NEW" -- requirements.txt && TXT_CHANGED=no
LOCK_CHANGED=yes; git diff --quiet "$PREV" "$NEW" -- requirements.lock && LOCK_CHANGED=no
if [ "$TXT_CHANGED" = yes ] && [ "$LOCK_CHANGED" = no ] && git cat-file -e "$NEW:requirements.lock" 2>/dev/null; then
  log "СТОП: requirements.txt изменился, а requirements.lock нет — впиши новые пакеты с точной версией в requirements.lock"
  exit 1
fi
if [ "$TXT_CHANGED" = yes ] || [ "$LOCK_CHANGED" = yes ]; then REQ_CHANGED=yes; else REQ_CHANGED=no; fi

# install_requirements() {
#   [ -x "$VENV/bin/python" ] || python3 -m venv "$VENV"
#   "$VENV/bin/pip" install --quiet --upgrade pip
#   "$VENV/bin/pip" install --quiet -r requirements.txt
# }
install_requirements() {
  [ -x "$VENV/bin/python" ] || python3 -m venv "$VENV"
  if [ ! -f requirements.lock ]; then          # старые коммиты без lock (откат на них)
    "$VENV/bin/pip" install --quiet -r requirements.txt || return 1
    return 0
  fi
  # pip не обновляем: его версия не влияет на код, а новая может вести себя иначе
  # || return 1 на каждом шаге: функция вызывается внутри if, где set -e не действует
  "$VENV/bin/pip" install --quiet --no-deps -r requirements.lock || return 1
  "$VENV/bin/pip" check || return 1
  # сверка: каждый пакет из lock стоит ровно той версии
  "$VENV/bin/python" - <<'PYEOF'
import importlib.metadata as m, re, sys
norm = lambda n: re.sub(r"[-_.]+", "-", n).lower()
have = {norm(d.name): d.version for d in m.distributions()}
want = {}
for line in open("requirements.lock", encoding="utf-8"):
    line = line.split("#")[0].strip()
    if "==" in line:
        n, v = line.split("==", 1); want[norm(n)] = v.strip()
bad = [f"{n}: нужно {v}, стоит {have.get(n)}" for n, v in want.items() if have.get(n) != v]
extra = sorted(set(have) - set(want) - {"pip"})
if extra: print("лишние пакеты (не в lock, не мешают):", ", ".join(extra))
if bad: print("НЕ СОВПАДАЕТ С requirements.lock:\n  " + "\n  ".join(bad)); sys.exit(1)
print(f"зависимости = requirements.lock ({len(want)} пакетов)")
PYEOF
}

# restart_and_check() {
#   sudo systemctl restart "$SERVICE"
#   local waited=0
#   until curl -fs -o /dev/null "$HEALTH_URL"; do
#     sleep 5
#     waited=$((waited + 5))
#     if [ "$waited" -ge "$HEALTH_TIMEOUT" ]; then return 1; fi
#   done
#   log "сервис ответил через ${waited} с"
# }
# Быстрое обнаружение падения: если процесс упал при запуске, systemd перезапускает его сам
# (Restart=always) и увеличивает счётчик NRestarts — тогда не ждём HEALTH_TIMEOUT, а сразу откатываем.
restart_and_check() {
  sudo systemctl restart "$SERVICE"
  local base now waited=0
  base=$(systemctl show "$SERVICE" -p NRestarts --value 2>/dev/null || echo 0)
  until curl -fs -o /dev/null "$HEALTH_URL"; do
    sleep 5
    waited=$((waited + 5))
    now=$(systemctl show "$SERVICE" -p NRestarts --value 2>/dev/null || echo 0)
    if [ "${now:-0}" -gt "${base:-0}" ] || systemctl is-failed --quiet "$SERVICE"; then
      log "сервис упал при запуске через ~${waited} с (автоперезапусков: $(( ${now:-0} - ${base:-0} ))) — не жду, откатываю"
      return 1
    fi
    if [ "$waited" -ge "$HEALTH_TIMEOUT" ]; then return 1; fi
  done
  log "сервис ответил через ${waited} с"
}

# Сервис работает от пользователя fgs и пишет служебные файлы в папку кода.
fix_owner() { if id fgs >/dev/null 2>&1; then chown -R fgs:fgs "$APP_DIR"; fi; }

git checkout --quiet --force --detach "$NEW"
fix_owner

if [ "$REQ_CHANGED" = yes ] || [ ! -x "$VENV/bin/python" ]; then
  log "ставлю зависимости (requirements.txt/.lock изменились или venv нет)"
  if ! install_requirements; then
    log "ОШИБКА установки зависимостей — возвращаю код и зависимости $PREV (сервис не перезапускался)"
    git checkout --quiet --force --detach "$PREV"
    fix_owner
    install_requirements || log "ВНИМАНИЕ: зависимости $PREV тоже не встали — нужна ручная проверка"
    exit 1
  fi
fi

if restart_and_check; then
  echo "$NEW" > "$FGS_HOME/DEPLOYED"
  log "OK: на сервере $NEW"
  exit 0
fi

log "ОШИБКА: $NEW не поднялся (упал при запуске или не ответил за ${HEALTH_TIMEOUT} с) — возвращаю $PREV"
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
