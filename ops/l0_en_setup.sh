#!/usr/bin/env bash
# Обновление отдельной установки английских фильтров (пре-фильтр + L0) на сервере — для проверки на данных прогонов.
# Работающий сервис не трогает: свой клон ветки en-prefilter в /opt/fgs/prefilter_en/src, своё окружение
# /opt/fgs/prefilter_en/venv; сервис fgs-backend не перезапускается, /opt/fgs/app и его окружение не меняются.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/l0_en_setup.sh. Убрать всё: rm -rf /opt/fgs/prefilter_en
set -euo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
REPO=https://github.com/z3dentalclinic-svg/semantic-agent-backend
PY=/opt/fgs/venv/bin/python

echo "сервис до: $(systemctl is-active fgs-backend || true); свободной памяти: $(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo) МБ"
id fgs >/dev/null 2>&1 || { echo "нет пользователя fgs — останов"; exit 1; }
[ -x "$PY" ] || { echo "нет $PY — останов"; exit 1; }

install -d -o fgs -g fgs -m 750 "$BASE"
if [ -d "$BASE/src/.git" ]; then
  sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH"
  sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
else
  sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" "$REPO" "$BASE/src"
fi
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"

[ -x "$BASE/venv/bin/python" ] || sudo -u fgs -H "$PY" -m venv "$BASE/venv"
for REQ in prefilter_en.requirements.txt l0_en.requirements.txt; do
  sudo -u fgs -H nice -n 19 "$BASE/venv/bin/pip" install --quiet --disable-pip-version-check --no-cache-dir \
       --only-binary=:all: --no-deps -r "$BASE/src/ops/$REQ"
done
echo "== библиотеки =="
sudo -u fgs -H "$BASE/venv/bin/pip" freeze --disable-pip-version-check
cd "$BASE/src"
echo "== самопроверка пре-фильтра =="
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.prefilter_selftest_en
echo "== самопроверка L0 =="
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l0_selftest_en
echo "== самопроверка L1.5 =="
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l15_selftest_en 2>&1 | grep -v "модель векторов недоступна"
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.l2_selftest_en
echo "== общая гео-база =="
GB=$(tr '\0' '\n' < "/proc/$(systemctl show -p MainPID --value fgs-backend)/environ" 2>/dev/null | grep -E '^GEOBASE_PATH=' || true)
echo "переменная сервиса: ${GB:-не задана (по умолчанию /var/data/geobase.sqlite)}"
ls -la /var/data/geobase.sqlite 2>/dev/null | awk '{print "файл базы:", $5, "байт,", $6, $7, $8}' || echo "файла /var/data/geobase.sqlite нет"
echo "сервис после: $(systemctl is-active fgs-backend || true); место: $(du -sh "$BASE" | cut -f1)"
