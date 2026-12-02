#!/usr/bin/env bash
# Приводит Python на сервере к точной копии Render: та же версия Python и те же версии всех пакетов
# (список берётся из последнего бэкапа: /opt/fgs/backup/render-*/packages.txt и runtime.txt).
# Старое окружение сохраняется как /opt/fgs/venv.prev — при ошибке возвращается обратно.
# Запуск: Actions → Server task → ops/python_sync.sh (на VPS от root).
set -euo pipefail

FGS_HOME=/opt/fgs
VENV=$FGS_HOME/venv
SERVICE=fgs-backend
BK=$(ls -d $FGS_HOME/backup/render-20* | sort | tail -1)   # только датированные папки (render-info — не бэкап)
# PKGS=$BK/packages.txt
# после появления requirements.lock эталон — он (там setuptools 81.0.0 для Natasha); список Render — только если lock нет
PKGS=$FGS_HOME/app/requirements.lock; [ -f "$PKGS" ] || PKGS=$BK/packages.txt
PY_VERSION=$(sed -n 's/^python=Python //p' "$BK/runtime.txt")
export UV_PYTHON_INSTALL_DIR=$FGS_HOME/python
log() { echo "[$(date -u '+%T')] $*"; }

log "бэкап: $BK; Python на Render: $PY_VERSION; пакетов: $(wc -l < "$PKGS")"
echo "--- пакеты Render ---"; cat "$PKGS"; echo "---"

log "проверка git bundle из бэкапа (клон во временную папку)"
rm -rf /tmp/bundle-check
git clone --quiet --mirror "$BK/git-mirror.bundle" /tmp/bundle-check
echo "bundle цел: $(git -C /tmp/bundle-check rev-list --all --count) коммитов, ветки: $(git -C /tmp/bundle-check branch --format='%(refname:short)' | tr '\n' ' ')"
rm -rf /tmp/bundle-check

log "установка Python $PY_VERSION"
if ! uv python install "$PY_VERSION"; then
  echo "uv не знает $PY_VERSION. Доступные 3.12:"; uv python list --all-versions 2>/dev/null | grep -E 'cpython-3\.12\.' | head -20; exit 1
fi

# pip ставится самим venv; остальное — строго версии с Render, без подбора зависимостей
grep -vE '^\s*(#|$)' "$PKGS" | grep -viE '^(pip)==' > /tmp/render-reqs.txt

log "новое окружение"
systemctl stop $SERVICE
rm -rf $FGS_HOME/venv.prev
mv $VENV $FGS_HOME/venv.prev
restore_prev() {
  log "ОШИБКА — возвращаю прежнее окружение"
  rm -rf $VENV; mv $FGS_HOME/venv.prev $VENV; systemctl start $SERVICE; exit 1
}
trap restore_prev ERR

uv venv --quiet --seed --python "$PY_VERSION" $VENV
$VENV/bin/python -V
$VENV/bin/pip install --quiet --no-deps -r /tmp/render-reqs.txt
$VENV/bin/pip check

log "сверка: установленные пакеты против Render"
$VENV/bin/python -c 'import importlib.metadata as m; print("\n".join(sorted(f"{d.name}=={d.version}" for d in m.distributions())))' > /tmp/vps-pkgs.txt
# сравниваем без учёта регистра и -/_ в именах
norm() { grep -vE '^\s*(#|$)' "$1" | tr 'A-Z_' 'a-z-' | grep -viE '^(pip|setuptools|wheel|packaging)==' | sort; }
if diff <(norm "$PKGS") <(norm /tmp/vps-pkgs.txt); then
  echo "СОВПАДАЕТ: все пакеты и версии как на Render"
else
  echo "РАСХОЖДЕНИЕ пакетов (< Render, > сервер)"; false
fi
echo "служебные (seed): $(grep -iE '^(pip|setuptools|wheel|packaging)==' /tmp/vps-pkgs.txt | tr '\n' ' ') | на Render: $(grep -iE '^(pip|setuptools|wheel|packaging)==' "$PKGS" | tr '\n' ' ')"

log "запуск сервиса"
systemctl start $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5))
  if [ $waited -ge 300 ]; then journalctl -u $SERVICE -n 60 --no-pager; false; fi
done
trap - ERR
echo "сервис ответил через ${waited} с на $($VENV/bin/python -V)"
echo "прежнее окружение (3.11) лежит в $FGS_HOME/venv.prev — удалить после полной проверки"
