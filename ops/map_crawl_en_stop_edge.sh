#!/usr/bin/env bash
# Остановка СВОЕГО ночного сбора (юнит fgs-map-crawl) на границе сидов: ждёт конца текущего сида и останавливает, чтобы память процесса началась с нуля. Запустить снова —
# ops/map_crawl_en_bg.sh: готовые сиды второй раз не спрашиваются, лишних запросов к Google нет. Сервис, парсеры, карта и фильтры не трогаются. На экран — только числа.
set -uo pipefail
L=/opt/fgs/prefilter_en/out/map-crawl/bg.log
n() { grep -c 'crawl-c1-.*МБ →' "$L"; }
A=$(n); echo "готово сидов в журнале: $A; $(date -u +%T)"
systemctl is-active --quiet fgs-map-crawl || { echo "сбор не идёт — ничего не делаю"; exit 0; }
for i in $(seq 1 320); do [ "$(n)" -gt "$A" ] && break; sleep 1; done
[ "$(n)" -gt "$A" ] || { echo "за 320 с сид не закончился — ничего не делаю"; exit 0; }
systemctl stop fgs-map-crawl; echo "остановлен на границе сидов: $(date -u +%T), готово $(n)"
exit 0
