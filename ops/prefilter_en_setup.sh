#!/usr/bin/env bash
# Отдельная установка английского пре-фильтра на сервере — для проверки на данных прогонов.
# Работающий сервис не трогает:
#   • код ветки en-prefilter кладётся своим клоном в /opt/fgs/prefilter_en/src (папка /opt/fgs/app не меняется);
#   • своё окружение Python — /opt/fgs/prefilter_en/venv (нужна библиотека wordfreq, которой нет у сервиса);
#   • сервис fgs-backend не перезапускается, его окружение и настройки не меняются.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/prefilter_en_setup.sh. Повторный запуск обновляет код.
# Убрать всё: rm -rf /opt/fgs/prefilter_en
set -euo pipefail
BASE=/opt/fgs/prefilter_en
BRANCH=en-prefilter
REPO=https://github.com/z3dentalclinic-svg/semantic-agent-backend
PY=/opt/fgs/venv/bin/python

echo "== сервер до установки =="
uname -m; nproc; free -m | sed -n 1,2p; df -h /opt | tail -1
echo "сервис: $(systemctl is-active fgs-backend || true)"
id fgs >/dev/null 2>&1 || { echo "нет пользователя fgs — останов"; exit 1; }
[ -x "$PY" ] || { echo "нет $PY — останов"; exit 1; }
"$PY" --version

install -d -o fgs -g fgs -m 750 "$BASE"
if [ -d "$BASE/src/.git" ]; then
  sudo -u fgs -H git -C "$BASE/src" fetch --quiet --depth 1 origin "$BRANCH"
  sudo -u fgs -H git -C "$BASE/src" checkout --quiet --force FETCH_HEAD
else
  sudo -u fgs -H git clone --quiet --depth 1 --branch "$BRANCH" "$REPO" "$BASE/src"
fi
echo "код: $(sudo -u fgs -H git -C "$BASE/src" log --format='%h %cd' --date=iso -1)"

[ -x "$BASE/venv/bin/python" ] || sudo -u fgs -H "$PY" -m venv "$BASE/venv"
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/pip" install --quiet --disable-pip-version-check --no-cache-dir \
     --only-binary=:all: --no-deps -r "$BASE/src/ops/prefilter_en.requirements.txt"
echo "== библиотеки =="
sudo -u fgs -H "$BASE/venv/bin/pip" freeze --disable-pip-version-check
cd "$BASE/src"
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -c "from wordfreq import zipf_frequency as z; print('wordfreq:', z('repair', 'en'), z('colour', 'en'))"
echo "== самопроверка на известных случаях =="
sudo -u fgs -H nice -n 19 "$BASE/venv/bin/python" -m parser.prefilter_selftest_en

echo "== сервер после установки =="
du -sh "$BASE" | cut -f1; free -m | sed -n 2p
echo "сервис: $(systemctl is-active fgs-backend || true)"
