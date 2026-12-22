#!/usr/bin/env bash
# 22.12 (Andrew «да», пункт 2): держать общую гео-базу (/var/data/geobase.sqlite, 3,2 ГБ) в кеше ОС.
# С 18.12 geo_garbage читает её с диска; после долгого перерыва без прогонов ОС выгружала её из памяти, и первый
# прогон ждал диск (22.12 17:50 — geo_garbage 35,6 с вместо 0,1 с). Таймер раз в 10 минут читает файл целиком с
# низким приоритетом (nice 19, ввод-вывод idle): если файл в кеше — это ~1 с, если выпал — он возвращается в кеш.
# Откат: systemctl disable --now fgs-geo-warm.timer
set -euo pipefail
cat > /usr/local/bin/fgs-geo-warm.sh <<'SH'
#!/bin/sh
# Прогрев общей гео-базы в кеше ОС (fgs-geo-warm.timer).
F=/var/data/geobase.sqlite
[ -f "$F" ] || { echo "geobase warm: нет файла"; exit 0; }
S=$(date +%s.%N)
cat "$F" > /dev/null
E=$(date +%s.%N)
echo "geobase warm: $(awk "BEGIN{printf \"%.1f\", $E-$S}") s"
SH
chmod 755 /usr/local/bin/fgs-geo-warm.sh
cat > /etc/systemd/system/fgs-geo-warm.service <<'UNIT'
[Unit]
Description=FGS: прогрев общей гео-базы в кеше ОС
After=fgs-backend.service

[Service]
Type=oneshot
User=fgs
Group=fgs
Nice=19
IOSchedulingClass=idle
ExecStart=/usr/local/bin/fgs-geo-warm.sh
UNIT
cat > /etc/systemd/system/fgs-geo-warm.timer <<'UNIT'
[Unit]
Description=FGS: прогрев общей гео-базы каждые 10 минут

[Timer]
OnBootSec=2min
OnUnitActiveSec=10min
AccuracySec=30s

[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable --now fgs-geo-warm.timer
systemctl start fgs-geo-warm.service
sleep 1
echo "--- таймер:"; systemctl list-timers fgs-geo-warm.timer --no-pager | head -3
echo "--- первый прогрев:"; journalctl -u fgs-geo-warm.service --no-pager -n 3 -o cat
echo "--- второй прогрев (файл уже в кеше):"; systemctl start fgs-geo-warm.service; journalctl -u fgs-geo-warm.service --no-pager -n 2 -o cat
echo "--- память:"; free -m
