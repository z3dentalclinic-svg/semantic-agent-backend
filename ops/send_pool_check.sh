#!/usr/bin/env bash
# Только чтение: сможет ли сервис открыть общий файл счётчиков (parser/send_pool_en.py) и нет ли помех для выкладки. Адресов и ключей не печатает.
set -uo pipefail
echo "сейчас $(date -u +%T) UTC; сервис: $(systemctl is-active fgs-backend || true), пользователь $(systemctl show fgs-backend -p User --value), запущен с $(systemctl show fgs-backend -p ActiveEnterTimestamp --value)"
echo "ограничения записи: ProtectSystem=$(systemctl show fgs-backend -p ProtectSystem --value) ReadWritePaths=$(systemctl show fgs-backend -p ReadWritePaths --value) PrivateTmp=$(systemctl show fgs-backend -p PrivateTmp --value)"
echo "выложено: $(cut -c1-7 /opt/fgs/DEPLOYED 2>/dev/null || echo '?')"
ls -ld /var/data /var/data/en_send_pool 2>/dev/null | awk '{print $1,$3,$4,$NF}'
ls -l /var/data/en_send_pool 2>/dev/null | awk 'NR>1{print $1,$3,$4,$5,$NF}'
sudo -u fgs test -w /var/data/en_send_pool/budget_v1.bin && echo "сервис может писать в файл счётчиков: да" || echo "сервис может писать в файл счётчиков: НЕТ"
echo "EN_SEND_* в переменных сервиса: $(grep -c '^EN_SEND_' /opt/fgs/.env 2>/dev/null || echo 0)"
echo "процессы, которые держат файл: $(fuser /var/data/en_send_pool/budget_v1.bin 2>/dev/null | wc -w)"
exit 0
