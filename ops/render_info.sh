#!/usr/bin/env bash
# Разведка на Render (только чтение, ничего не меняет): где код, какой Python и пакеты,
# что лежит на диске /var/data, какие переменные заданы (только имена).
# Запуск: Actions → Server task → ops/render_info.sh (выполняется на VPS от root, ходит на Render по SSH).
set -uo pipefail

RENDER_SSH="srv-d4ppl263jp1c73954mi0@ssh.virginia.render.com"
KEY=/root/.ssh/render_pull
OUT=/opt/fgs/backup/render-info
install -d -m 700 /opt/fgs/backup "$OUT"

R() { ssh -i "$KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=20 "$RENDER_SSH" "$@"; }

echo "== связь с Render =="
# </dev/null обязательно: сам скрипт приходит на stdin (bash -s), ssh иначе съест его остаток
if ! R 'echo connected; hostname; id; uname -srm' </dev/null; then
  echo "НЕТ СВЯЗИ: ключ не добавлен в Render или адрес неверный"; exit 1
fi
ssh-keygen -F ssh.virginia.render.com -l 2>/dev/null | tail -1

R 'bash -s' > "$OUT/info.txt" 2>&1 <<'REMOTE'
echo "== рабочая папка и код =="
for d in /opt/render/project/src "$PWD"; do [ -d "$d" ] && echo "$d"; done | sort -u
cd /opt/render/project/src 2>/dev/null || true
echo "pwd=$(pwd)"
ls -la
echo "RENDER_GIT_COMMIT=${RENDER_GIT_COMMIT:-?}"
git rev-parse HEAD 2>/dev/null || true
echo
echo "== python =="
for p in /opt/render/project/src/.venv/bin/python "$(command -v python)" "$(command -v python3)"; do
  [ -x "$p" ] && echo "$p -> $("$p" -V 2>&1)"
done
PY=/opt/render/project/src/.venv/bin/python; [ -x "$PY" ] || PY=$(command -v python3)
echo "используется: $PY"
echo
echo "== pip freeze =="
"$PY" -m pip freeze 2>/dev/null
echo
echo "== /var/data =="
df -h /var/data 2>/dev/null
du -sh /var/data/* 2>/dev/null
find /var/data -maxdepth 3 -printf '%y %10s %TY-%Tm-%Td %p\n' 2>/dev/null | sort -k4 | head -300
echo
echo "== файлы кода, которых нет в git (если git есть) =="
git status --porcelain --ignored 2>/dev/null | head -100
echo
echo "== кэши моделей вне /var/data =="
du -sh /tmp/fastembed_cache ~/.cache/* ~/nltk_data /opt/render/nltk_data 2>/dev/null
echo
echo "== переменные окружения (только имена) =="
env | cut -d= -f1 | grep -E '^[A-Z][A-Z0-9_]*$' | sort | tr '\n' ' '
echo
echo "== ресурсы =="
nproc; free -h 2>/dev/null || cat /proc/meminfo | head -3
cat /sys/fs/cgroup/memory.max 2>/dev/null
REMOTE
echo "код выхода разведки: $?"
cat "$OUT/info.txt"
