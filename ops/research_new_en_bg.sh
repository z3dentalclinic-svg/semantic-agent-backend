#!/usr/bin/env bash
# Исследовательские прогоны EN-парсеров на пяти новых сидах (Великобритания, Лондон) и сразу фильтры — в фоне (parser/research_new_en.py).
# Andrew 31.12.2026, 22:28–22:55: прогнать новые сиды на нынешних ресерч-парсерах, каждый готовый сид сразу отправлять в фильтры (платная часть
# разрешена заранее), показывать этап парсинга. Парсеры запускаются обычными очередями рабочего сервиса; код и сервис не меняются и не перезапускаются.
# Очередь Actions не держит; состояние — ops/research_new_en_status.sh, остановка — ops/research_new_en_stop.sh. На экран — только числа.
# Запуск: Actions → «Server task» → ветка en-research-new → ops/research_new_en_bg.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-research-new
SRC="$BASE/src_research"
SVC_PY=/opt/fgs/venv/bin/python
UNIT=fgs-research-new

[ -x "$BASE/venv/bin/python" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
free_mb() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(free_mb) МБ; ядер $(nproc)"
if systemctl is-active --quiet $UNIT; then echo "исследование уже идёт — второй раз не запускаю"; exit 0; fi

URL=$(sudo -u fgs -H git -C "$BASE/src" remote get-url origin)
if [ ! -d "$SRC/.git" ]; then
  sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" "$URL" "$SRC" || { echo "не удалось скачать код"; exit 1; }
fi
sudo -u fgs -H git -C "$SRC" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$SRC" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$SRC" log --format='%h %cd' --date=iso -1)"
SITE=$("$BASE/venv/bin/python" -c 'import site; print(site.getsitepackages()[0])')

# 0.4 (Andrew 31.12.2026, 23:56 «да давай так»): код тестового парсера — ветка en-test-parsers в отдельной папке; после каждого готового сида,
# пока пул свободен, скрипт исследования запускает на этом сиде тестовый парсер. Сервис и исследовательские парсеры не меняются.
TSRC="$BASE/src_test"
if [ ! -d "$TSRC/.git" ]; then
  sudo -u fgs -H git clone --quiet --depth 1 --branch en-test-parsers "$URL" "$TSRC" || echo "код тестового парсера не скачался — тест будет пропущен"
fi
if [ -d "$TSRC/.git" ]; then
  sudo -u fgs -H git -C "$TSRC" fetch --quiet --depth 1 origin en-test-parsers && sudo -u fgs -H git -C "$TSRC" checkout --quiet --force FETCH_HEAD
  echo "код тестового парсера: $(sudo -u fgs -H git -C "$TSRC" log --format='%h %cd' --date=iso -1)"
  install -d -o fgs -g fgs -m 770 /var/data/en_send_pool
  # проверка без сети: тестовый парсер загружается в окружении сервера и собирает список запросов (в Google ничего не уходит)
  systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$TSRC" -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
    -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E EN_EXTRA_SITE="$SITE" -p Nice=10 -p MemoryMax=1500M -p RuntimeMaxSec=120 \
    "$SVC_PY" -c '
import os, time
t = time.time()
import parser.test_parser_en as T
import parser.send_pool_en as SP
from utils.proxy_pool import ProxyPool
M = T.map_data(); R = T.requests_from_generators(T.ROOT, "delivery service", M["links"]); P = T.probe_requests(T.ROOT, "delivery service")
q = T.RequestQueue("delivery service", R, M["tables"], M["rules"], 3000)
print(f"проверка тестового парсера без сети: {T.TEST_PARSER_EN_BUILD}, {SP.SEND_POOL_EN_BUILD}; связок {len(M[chr(108)+chr(105)+chr(110)+chr(107)+chr(115)])}, запросов {len(R)}, кандидатов {len(q.R)}, проба {len(P)}, первые 10 выбраны: {len(q.next_batch())}; адресов в пуле {len(ProxyPool.get_all_proxies())}; файл счётчика доступен: {os.access(os.path.dirname(SP.BUDGET_PATH), os.W_OK)}; {time.time() - t:.1f} с")
' 2>&1 | grep -vE 'Warning|warn' | tail -n 4 | cut -c1-400 || echo "проверка тестового парсера не прошла"
fi

ENVV=()
if [ "${PID:-0}" != "0" ] && [ -r "/proc/$PID/environ" ]; then
  while IFS= read -r L; do [ -n "$L" ] && ENVV+=(-E "$L"); done < <(tr '\0' '\n' < "/proc/$PID/environ" | grep -E '^((SUFFIX|PREFIX|INFIX|MISSED)_EN_RUNS_DIR|GEOBASE_PATH)=' || true)
fi
for P in suffix prefix infix missed; do
  V="$(echo "$P" | tr a-z A-Z)_EN_RUNS_DIR"
  case " ${ENVV[*]:-}" in *" $V="*) continue ;; esac
  for D in "/var/data/${P}_en_runs" "/opt/fgs/app/${P}_en_runs"; do
    if [ -d "$D" ]; then ENVV+=(-E "$V=$D"); break; fi
  done
done
case " ${ENVV[*]:-}" in *" GEOBASE_PATH="*) ;; *) ENVV+=(-E "GEOBASE_PATH=/var/data/geobase.sqlite") ;; esac
install -d -o fgs -g fgs -m 750 "$BASE/out" "$BASE/out/research-new"
echo "=== $(date -u +'%F %T') UTC запуск" >> "$BASE/out/research-new/bg.log"; chown fgs:fgs "$BASE/out/research-new/bg.log"

# память: цепочке фильтров нужно до 4,6 ГБ; при нехватке ядро останавливает цепочку, а не сервис и не сам скрипт (OOMPolicy=continue)
systemd-run --quiet --collect --unit=$UNIT -p User=fgs -p WorkingDirectory="$SRC" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E PYTHONUNBUFFERED=1 -E EN_EXTRA_SITE="$SITE" -E EN_TEST_SRC="$BASE/src_test" "${ENVV[@]}" \
  -p Nice=5 -p OOMScoreAdjust=900 -p MemoryMax=4700M -p OOMPolicy=continue -p RuntimeMaxSec=86400 -p UMask=0027 \
  -p StandardOutput="append:$BASE/out/research-new/bg.log" -p StandardError="append:$BASE/out/research-new/bg.log" \
  "$SVC_PY" -m parser.research_new_en --out-base "$BASE/out" || { echo "не удалось запустить"; exit 1; }
sleep 20
echo "запущено: $(systemctl is-active $UNIT || true)"
tail -n 6 "$BASE/out/research-new/bg.log" | cut -c1-220
exit 0
