#!/usr/bin/env bash
# Сравнение старой geo.sqlite и общей гео-базы по названиям (мои проверочные слова, не данные прогонов):
# есть ли название в старой базе, с какими классом/населением; сколько в общей базе мест-районов (PPLX)
# и мест без населения среди «городов» для geo_garbage. Только чтение. Вывод открытый.
set -euo pipefail
OLD=/var/data/geo.sqlite
NEW=/var/data/geobase.sqlite
echo "== старая база: таблицы"
sqlite3 "file:$OLD?mode=ro&immutable=1" ".tables" 2>&1 | head -5
sqlite3 "file:$OLD?mode=ro&immutable=1" "PRAGMA table_info(geo);" 2>&1 | head -12
for n in "алиф" "сомон" "ширак" "каменная горка" "шереметьево" "утена" "тарту" "мустамяэ" "арабкир" "мустакиви" "зябликово" "лори" "машине" "бруклин" "манхэттен" "сохо"; do
  o=$(sqlite3 "file:$OLD?mode=ro&immutable=1" "SELECT country||' '||fclass||' нас.'||pop FROM geo WHERE name='$n' ORDER BY pop DESC LIMIT 3;" 2>&1 | tr '\n' ';')
  b=$(sqlite3 "file:$NEW?mode=ro&immutable=1" "SELECT DISTINCT p.cc||' '||p.fclass||'/'||p.fcode||' нас.'||p.pop FROM name n JOIN place p ON p.gid=n.gid WHERE n.key='$n' AND p.fclass IN ('P','A','T') ORDER BY p.pop DESC LIMIT 4;" 2>&1 | tr '\n' ';')
  echo "$n | старая: ${o:-нет} | общая: ${b:-нет}"
done
echo "== общая база: строки name→place для geo_garbage (P/A/T)"
sqlite3 "file:$NEW?mode=ro&immutable=1" "SELECT p.fclass||'/'||CASE WHEN p.fcode='PPLX' THEN 'PPLX' ELSE 'прочие' END, CASE WHEN p.pop=0 THEN 'нас.0' ELSE 'нас.>0' END, COUNT(DISTINCT n.key) FROM name n JOIN place p ON p.gid=n.gid WHERE p.fclass IN ('P','A','T') GROUP BY 1,2;"
echo "== старая база: всего названий"
sqlite3 "file:$OLD?mode=ro&immutable=1" "SELECT fclass, CASE WHEN pop=0 THEN 'нас.0' ELSE 'нас.>0' END, COUNT(DISTINCT name) FROM geo GROUP BY 1,2;" 2>&1 | head
