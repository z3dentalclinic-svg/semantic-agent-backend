#!/usr/bin/env bash
# Бриф (консилиум) моделей по двум самым дорогим блокам EN-карты (пары букв; изменённое слово сида + буква) (parser/l3_brief_en.py).
# ПЛАТНЫЕ вызовы: по одному на модель (OpenAI, Anthropic, Gemini, DeepSeek, Groq); предел ответа ограничивает цену вызова.
# Ничего не удаляет и не меняет: фильтры и сервис не трогает. Ключи процесс получает из настроек сервиса
# (EnvironmentFile); на экран они не выводятся. На экран — ответы моделей и числа; ключей из прогонов в вопросе нет.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/map_en_brief.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# ONLY=""                                 # модели через запятую; пусто — все из ops/map_en_brief.json
ONLY="astra,hydro"                      # Andrew 29.12, 05:25: через API только gpt-6.3-astra и gemini-4-hydrogen, остальные — через вкладки его браузера

[ -d "$BASE/src" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"; }
echo "до: $(svc_state)"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"

ARGS="--brief ops/map_en_brief.json"
[ -n "$ONLY" ] && ARGS="$ARGS --only $ONLY"
# первая отправка (предел 8000, ответы пустые) шла той же командой с модулем parser.l3_brief_en:
#   "$SVC_PY" -m parser.l3_brief_en $ARGS 2>&1 | grep -vE '^\s*$' || echo "бриф завершился с ошибкой"
# shellcheck disable=SC2086
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=3000 \
  "$SVC_PY" -m parser.map_brief_en $ARGS 2>&1 | grep -vE '^\s*$' || echo "бриф завершился с ошибкой"
echo "после: $(svc_state)"
