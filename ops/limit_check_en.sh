#!/usr/bin/env bash
# Проверка без сети перед живым разбором (parser/limit_check_en.py): в Google ничего не уходит. На экран — числа.
set -uo pipefail
BASE=/opt/fgs/prefilter_en
SRC="$BASE/src_limit_seeds"
[ -d "$SRC/.git" ] || sudo -u fgs -H git clone --quiet --depth 1 --branch en-limit-live https://github.com/z3dentalclinic-svg/semantic-agent-backend "$SRC" || { echo "не удалось получить код"; exit 1; }
SVC_PY=/opt/fgs/venv/bin/python
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin en-limit-live && sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
ENVV=()
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  while IFS= read -r L; do [ -n "$L" ] && ENVV+=(-E "$L"); done < <(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^((SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR)=' || true)
fi
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " ${ENVV[*]:-}" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV+=(-E "$V=$D"); break; fi
  done
done
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$SRC" -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" "${ENVV[@]}" \
  -p Nice=15 -p OOMScoreAdjust=900 -p MemoryMax=1500M -p RuntimeMaxSec=900 -p UMask=0027 \
  "$SVC_PY" -m parser.limit_check_en --out-base "$BASE/out" 2>&1 | cut -c1-3400
exit 0
