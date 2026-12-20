#!/usr/bin/env bash
# Ночная платная проверка 56 проблемных заданий (Andrew 20.12: «выбери 50-60 проблемных датасетов … и запусти только
# на них»; «скрипт, чтобы запустить прогон на ночь: если интернет оборвётся — чтобы ты мог утром прочитать»).
#
# Всё идёт на сервере, в своей службе night-check: обрыв связи у Andrew или у GitHub прогон не останавливает.
#  1. Ждёт, пока Gemini начнёт отвечать (лимит расходов в AI Studio применяется ~10 мин): проверка раз в 5 мин,
#     не дольше WAIT_MIN минут. Не дождался — прогон не запускается (деньги не тратятся).
#  2. Запускает повтор rlN (служба regtest-replay) на заданиях ONLY с цепочкой all (geo_exist, L1.5, L2, L3).
#  3. Пока идёт повтор — раз в 10 мин проверяет Gemini. Если он снова отвечает 429 (лимит кончился) дважды подряд —
#     останавливает повтор, чтобы не копить задания с ошибками.
#  4. Всё пишет в /var/data/regtest/night.log (время, метка, ход, причина остановки) — утром читает ops/night_report.sh.
#
# Запуск — только по слову Andrew: Actions → Server task → ops/night_check.sh (на VPS от root).
set -euo pipefail
D=/var/data/regtest
WAIT_MIN=120
ONLY="tj-C02 kz-C02 uz-C02 am-C02 by-C02 kg-C02 ua-C02 ge-C02 kz-C05 ua-C05 uz-C05 tj-C05 by-C05 kg-C05 az-C05 ru-C05 by-C06 kz-C06 am-C06 uz-C06 ru-C06 ua-C06 ge-C06 md-C06 lt-C00 lv-C00 ua-C00 kz-C00 am-C00 tm-C00 by-C00 tj-C00 ru-C08 kz-C08 tj-C08 ua-C08 uz-C08 by-C08 am-C03 ru-C03 by-C04 am-C09 kz-C09 kg-L05 am-L05 tj-L09 ru-L09 by-C01 by-L08 by-L03 ru-L03 uz-L07 ru-L01 am-L06 kz-L06 by-L06"
FILTERS="all"

if systemctl is-active --quiet night-check; then echo "ночная проверка уже идёт"; exit 0; fi
if systemctl is-active --quiet regtest-replay; then echo "идёт другой повтор — ночную проверку не запускаю"; exit 0; fi
[ -f "$D/replay.py" ] && [ -f "$D/jobs_all.json" ] || { echo "нет $D/replay.py или jobs_all.json — сначала ops/regtest_replay.sh"; exit 1; }

cat > "$D/night_worker.sh" <<'WORKER_EOF'
#!/usr/bin/env bash
set -uo pipefail
D=/var/data/regtest
LOG="$D/night.log"
log() { echo "$(date -u '+%Y-%m-%d %H:%M:%S UTC') $*" >> "$LOG"; }
ping_gemini() {   # печатает HTTP-код одного крошечного запроса (ключ не выводится)
  set -a; . /opt/fgs/.env; set +a
  curl -s -o /dev/null -w '%{http_code}' --max-time 60 \
    "https://generativelanguage.googleapis.com/v1beta/models/gemini-3.6-flash:generateContent?key=$GEMINI_API_KEY" \
    -H "Content-Type: application/json" -d '{"contents":[{"parts":[{"text":"ok"}]}],"generationConfig":{"maxOutputTokens":1}}'
}
log "старт ночной проверки; заданий: $(echo $NIGHT_ONLY | wc -w); цепочка: $NIGHT_FILTERS; DEPLOYED $(cut -c1-12 /opt/fgs/DEPLOYED 2>/dev/null)"

# 1. ждём Gemini
waited=0
while true; do
  code=$(ping_gemini || echo 000)
  if [ "$code" = "200" ]; then log "Gemini отвечает (200)"; break; fi
  if [ "$waited" -ge "$NIGHT_WAIT_MIN" ]; then
    log "Gemini не ответил за $NIGHT_WAIT_MIN мин (последний код $code) — прогон НЕ запущен"; exit 0
  fi
  log "Gemini: $code — жду 5 мин"
  sleep 300; waited=$((waited+5))
done

# 2. запуск повтора
N=0; while [ -e "$D/rl$N" ]; do N=$((N+1)); done
TAG="rl$N"
install -d -o fgs -g fgs -m 750 "$D/$TAG"
systemd-run --unit=regtest-replay --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p StandardOutput=append:$D/$TAG/replay.out -p StandardError=append:$D/$TAG/replay.out \
  -E REPLAY_ONLY="$NIGHT_ONLY" -E REPLAY_FILTERS="$NIGHT_FILTERS" \
  /opt/fgs/venv/bin/python -u "$D/replay.py" "$TAG" >/dev/null 2>&1
echo "$TAG" > "$D/night_tag"
log "повтор $TAG запущен"
sleep 20

# 3. следим
bad=0
while systemctl is-active --quiet regtest-replay; do
  sleep 600
  st=$(python3 -c "import json;d=json.load(open('$D/$TAG/_status.json'));print(d.get('done'),'/',d.get('total'),'ошибок',len(d.get('errors') or []))" 2>/dev/null || echo "?")
  code=$(ping_gemini || echo 000)
  log "ход $TAG: $st; Gemini $code"
  if [ "$code" = "429" ]; then bad=$((bad+1)); else bad=0; fi
  if [ "$bad" -ge 2 ]; then
    systemctl stop regtest-replay || true
    log "Gemini дважды подряд 429 (лимит расходов) — повтор $TAG ОСТАНОВЛЕН на $st"
    exit 0
  fi
done
st=$(python3 -c "import json;d=json.load(open('$D/$TAG/_status.json'));print(d.get('state'),d.get('done'),'/',d.get('total'),'ошибок',len(d.get('errors') or []),'сек',d.get('secs'))" 2>/dev/null || echo "?")
log "повтор $TAG закончился: $st"
WORKER_EOF
chmod 750 "$D/night_worker.sh"

: > "$D/night.log"
systemd-run --unit=night-check --collect \
  -E NIGHT_ONLY="$ONLY" -E NIGHT_FILTERS="$FILTERS" -E NIGHT_WAIT_MIN="$WAIT_MIN" \
  /bin/bash "$D/night_worker.sh"
sleep 5
echo "ночная проверка запущена (служба night-check); журнал: $D/night.log"
cat "$D/night.log"
