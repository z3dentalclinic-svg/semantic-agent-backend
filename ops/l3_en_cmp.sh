#!/usr/bin/env bash
# Сверка моделей для L3 английской цепочки на старой инструкции русского L3 (parser/l3_cmp_en.py).
# ПЛАТНЫЕ вызовы: OpenAI, Anthropic, Gemini, DeepSeek, Groq. Расход ограничен потолками BUDGET (на запуск) и CAP (на вариант).
# Ничего не удаляет и не меняет: читает готовые результаты цепочки из /opt/fgs/prefilter_en/out, сервис не трогает.
# Ключи процесс получает из настроек сервиса (EnvironmentFile); на экран они не выводятся.
# На экран — только числа, отпечатки и строки ответов 1/0 (ключи не печатаются).
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l3_en_cmp.sh
set -uo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
SVC_PY=/opt/fgs/venv/bin/python
# первый запуск 21.12.2026: слабые и дешёвые модели, все уровни размышления
# GROUP="weak"                          # weak | mid | strong | all; пусто — берётся ONLY
# ONLY=""                               # варианты через запятую (luna:low,haiku); пусто — берётся GROUP
# второй запуск 21.12.2026: средние модели + повтор Groq в 2 потока (в первом запуске Groq упёрся в предел запросов в минуту)
# GROUP=""
# ONLY="terra,sol,sonnet,g36,g37,g38,hydro,dspro,oss20,oss120,qwen"     # запуск шёл 20 минут и был прерван: общая очередь задач сервера
# третий запуск 21.12.2026: сильные модели OpenAI и Anthropic, короткий запуск (не дольше 7 минут)
GROUP=""
# ONLY="astra,opus,fable"
# четвёртый запуск 21.12.2026: Gemini 4 на низком уровне размышления
# ONLY="neon:low,argon:low,carbon:low"          # argon: поставщик ответил, что модель больше недоступна
# пятый запуск 21.12.2026: Gemini 4 на среднем уровне
# ONLY="neon:medium,carbon:medium"
# шестой запуск 21.12.2026: пробные варианты инструкции на Luna (дёшево): справка, уточнения, правила, инструкция L2.5
# ONLY="luna:low,luna:high"
# восьмой запуск 21.12.2026: вторая редакция правил на остальных моделях (честное сравнение точности на точной инструкции)
# ONLY="sol:high,astra:medium,terra:medium,luna:none,luna:medium,opus:low,sonnet:high,haiku:high,neon:low,g36:high,fl35:high,hydro:low,g38:medium,dsflash:high"
# девятый запуск 21.12.2026: повтор лучших на второй редакции правил (насколько результат устойчив)
# ONLY="hydro:low,g38:medium,terra:medium,luna:low,luna:high,opus:low"
# десятый запуск 21.12.2026: реальная скорость на 1 200 ключах (60 пачек одновременно, 64 потока) — три модели
# ONLY="luna:low,terra:medium,hydro:low"
# WANT="ops/l3_en_want_speed.json"      # набор ключей; по умолчанию размеченный датасет ops/l3_en_want.json
# одиннадцатый запуск 22.12.2026: что L3 решит по ключам без уточнения сида, которые L2 0.5 пропускает дальше по частым словам
# хвоста (emergency tyre fitting near me и другие, 105 ключей); справки — от Astra, нынешнего автора справки
ONLY="hydro:low,terra:medium"
# WANT="ops/l3_en_want_far.json"
# CARDS="ops/l3_en_cards_astra.json"    # справки о сидах; по умолчанию ops/l3_en_cards.json
# WANTNAME="far"
# двенадцатый запуск 22.12.2026: третья редакция правил (rules3 — одна новая строка про уточнение сида) на тех же 105 ключах
# и на 86 ключах про кредитную карту при сиде «car hire no deposit»
# WANT="ops/l3_en_want_far2.json"
# WANTNAME="far2"
# тринадцатый запуск 22.12.2026 (ночь): РАБОЧАЯ инструкция (rules2, без правок), в строку «Уточнения сида» дописаны замены,
# подтверждённые данными парсинга (L1.5 0.9); 86 ключей про кредитную карту и 49 ключей без условия при сиде «car hire no deposit»
WANT="ops/l3_en_want_cc.json"
WANTNAME="cc"
CARDS="ops/l3_en_cards_astra_repl.json"
# PROMPT="card,cardq,rules,l25"          # варианты инструкции через запятую; old — старая
# седьмой запуск 21.12.2026: вторая редакция правил на Luna
# PROMPT="rules2,rules2nc"
# PROMPT="rules2"
# PROMPT="rules3"
PROMPT="rules2"
MAXSEC=420                              # после этого времени новые варианты не запускаются
# THREADS=32                            # потоков на вариант (пачек 28 — все идут одновременно)
THREADS=64
# BUDGET="1.00"                         # потолок расхода на запуск, $
# CAP="0.50"                            # потолок ожидаемой цены одного варианта, $
# BUDGET="4.00"
# CAP="1.00"
# BUDGET="3.00"
# CAP="1.20"
# BUDGET="2.20"
# CAP="0.60"
# BUDGET="0.60"
# CAP="0.30"
# BUDGET="0.50"
# CAP="0.40"
BUDGET="0.07"
CAP="0.06"

[ -d "$BASE/src" ] || { echo "нет установки — сначала ops/l0_en_setup.sh"; exit 1; }
[ -x "$SVC_PY" ] || { echo "нет $SVC_PY — останов"; exit 1; }
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
svc_state() { echo "сервис: $(systemctl is-active fgs-backend || true); в памяти $(awk '/VmRSS/ {print int($2/1024)}' "/proc/$PID/status" 2>/dev/null || echo '?') МБ; свободной памяти $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"; }
echo "до: $(svc_state)"
sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH" || { echo "не удалось обновить код"; exit 1; }
sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"

ARGS="--out-base $BASE/out --want ${WANT:-ops/l3_en_want.json} --threads $THREADS --budget $BUDGET --cap $CAP --save $BASE/out/l3cmp --max-seconds ${MAXSEC:-420} --prompt ${PROMPT:-old}"
[ -n "${CARDS:-}" ] && ARGS="$ARGS --cards $CARDS"
[ -n "${WANTNAME:-}" ] && ARGS="$ARGS --want-name $WANTNAME"
[ -n "$GROUP" ] && ARGS="$ARGS --group $GROUP"
[ -n "$ONLY" ] && ARGS="$ARGS --only $ONLY"
# shellcheck disable=SC2086
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$BASE/src" \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env \
  -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -p Nice=10 -p RuntimeMaxSec=900 \
  "$SVC_PY" -m parser.l3_cmp_en $ARGS 2>&1 | grep -vE '^\s*$' || echo "сверка завершилась с ошибкой"
echo "после: $(svc_state)"
