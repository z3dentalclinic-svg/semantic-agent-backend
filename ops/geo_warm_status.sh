#!/usr/bin/env bash
# Состояние прогрева гео-базы: строки «geobase warm» и расход CPU по запускам. Только чтение.
journalctl -u fgs-geo-warm.service --no-pager -o short-iso --since "-2h" | grep -E "geobase warm|Consumed" | tail -12
systemctl list-timers fgs-geo-warm.timer --no-pager | head -3
free -m | head -2
