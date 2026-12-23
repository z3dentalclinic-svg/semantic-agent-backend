#!/usr/bin/env bash
# Что занимает память сервера. ТОЛЬКО ЧТЕНИЕ: ничего не меняет, не перезапускает и не удаляет.
# На экран — имена процессов и числа; переменные окружения, адреса и ключи не выводятся.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/mem_diag_en.sh
set -uo pipefail
mb() { awk -v k="$1" '$1==k":" {print int($2/1024)}' /proc/meminfo; }
echo "== машина: ядер $(nproc), работает $(awk '{printf "%.1f суток", $1/86400}' /proc/uptime), нагрузка $(cut -d' ' -f1-3 /proc/loadavg)"
echo "== память, МБ"
for K in MemTotal MemFree MemAvailable Buffers Cached SwapCached AnonPages Mapped Shmem Slab SReclaimable SUnreclaim PageTables KernelStack SwapTotal SwapFree Committed_AS; do printf '  %-14s %s\n' "$K" "$(mb $K)"; done
echo "  swappiness $(cat /proc/sys/vm/swappiness), overcommit $(cat /proc/sys/vm/overcommit_memory)"
echo "  подкачка: $(swapon --show=NAME,TYPE,SIZE,USED --noheadings 2>/dev/null | tr '\n' ';')"
echo "== обмен с подкачкой за 5 секунд (si/so — КБ/с, wa — ожидание диска)"
vmstat 1 6 2>/dev/null | awk 'NR==2 || NR>3' | cut -c1-110
echo "== давление на память (PSI)"; cat /proc/pressure/memory 2>/dev/null; cat /proc/pressure/io 2>/dev/null | head -1
echo "== процессы: память + подкачка, МБ (первые 25)"
printf '  %7s %7s %7s %7s %5s %9s  %s\n' сумма RSS swap пик нитей живёт,ч имя
for P in /proc/[0-9]*; do
  [ -r "$P/status" ] || continue
  awk -v pid="${P#/proc/}" '/^Name:/{n=$2} /^VmRSS:/{r=$2} /^VmSwap:/{s=$2} /^VmHWM:/{h=$2} /^Threads:/{t=$2} END{if(r+s>5000) printf "%d %d %d %d %d %s %s\n",(r+s)/1024,r/1024,s/1024,h/1024,t,pid,n}' "$P/status" 2>/dev/null
done | sort -rn | head -25 | while read -r A R S H T PID N; do
  E=$(ps -o etimes= -p "$PID" 2>/dev/null | tr -d ' '); M=$(tr '\0' '\n' < "/proc/$PID/cmdline" 2>/dev/null | grep -A1 -xE -- '-m' | tail -1 | grep -oE '^[A-Za-z0-9_.]+' | cut -c1-40)
  printf '  %7s %7s %7s %7s %5s %9s  %s %s\n' "$A" "$R" "$S" "$H" "$T" "$(awk -v e="${E:-0}" 'BEGIN{printf "%.1f",e/3600}')" "$N" "$M"
done
echo "== службы по памяти (cgroup), МБ"
for C in /sys/fs/cgroup/system.slice/*.service /sys/fs/cgroup/user.slice; do
  [ -r "$C/memory.current" ] || continue
  echo "$(( $(cat "$C/memory.current") / 1048576 )) $(( $(cat "$C/memory.swap.current" 2>/dev/null || echo 0) / 1048576 )) $(basename "$C")"
done | sort -rn | head -12 | awk '{printf "  %6d + подкачка %5d  %s\n",$1,$2,$3}'
echo "== сервис fgs-backend"
systemctl show fgs-backend -p ActiveState -p ActiveEnterTimestamp -p NRestarts -p MemoryCurrent -p MemoryPeak -p MemorySwapCurrent -p MemoryHigh -p MemoryMax -p MemorySwapMax -p TasksCurrent 2>/dev/null | sed 's/^/  /'
CG=/sys/fs/cgroup/system.slice/fgs-backend.service
[ -r $CG/memory.stat ] && awk '/^(anon|file|kernel|slab|pagetables|file_mapped|inactive_anon|active_anon|inactive_file|active_file|swapcached|pgmajfault|workingset_refault_anon|workingset_refault_file) /{v=$2; if($1!~/pgmaj|refault/) v=int($2/1048576)" МБ"; printf "  %-24s %s\n",$1,v}' $CG/memory.stat
PID=$(systemctl show -p MainPID --value fgs-backend 2>/dev/null || echo 0)
if [ "${PID:-0}" != "0" ]; then
  echo "  процессов в сервисе: $(cat $CG/cgroup.procs 2>/dev/null | wc -l)"
  echo "== из чего состоит память главного процесса сервиса, МБ (в памяти / в подкачке)"
  awk '/^[0-9a-f]+-[0-9a-f]+ /{n=$6; if(n=="")n="[анонимная]"; sub(/.*\//,"",n); rng=$1} /^Rss:/{r[n]+=$2} /^Swap:/{s[n]+=$2} /^Size:/{z[n]+=$2} END{for(i in r) printf "%d %d %d %s\n",(r[i]+s[i])/1024,r[i]/1024,s[i]/1024,i}' "/proc/$PID/smaps" 2>/dev/null | sort -rn | head -22 | awk '{printf "  %6d = %6d + %6d  %s\n",$1,$2,$3,$4}'
  echo "== самые большие анонимные куски главного процесса, МБ (в памяти / в подкачке)"
  awk '/^[0-9a-f]+-[0-9a-f]+ /{n=$6} /^Rss:/{r=$2} /^Swap:/{if(n==""||n=="[heap]") printf "%d %d %d %s\n",(r+$2)/1024,r/1024,$2/1024,(n==""?"mmap":n)}' "/proc/$PID/smaps" 2>/dev/null | sort -rn | awk '{a[NR]=$0; t+=$1} END{for(i=1;i<=18&&i<=NR;i++) print "  "a[i]; print "  всего анонимной: " t " МБ в " NR " кусках"}'
fi
echo "== убийства процессов из-за нехватки памяти (журнал ядра, 14 дней)"
journalctl -k --since "-14 days" --no-pager 2>/dev/null | grep -iE 'out of memory|oom-kill|killed process' | sed -E 's/^([A-Z][a-z]+ [0-9 ]+ [0-9:]+) [^ ]+ /\1 /' | cut -c1-230 | tail -14
echo "== запуски и остановки сервиса (7 дней)"
journalctl -u fgs-backend --since "-7 days" --no-pager -o short 2>/dev/null | grep -E 'systemd\[1\]' | sed -E 's/^([A-Z][a-z]+ [0-9 ]+ [0-9:]+) [^ ]+ /\1 /' | cut -c1-170 | tail -24
echo "== таймеры и задания"
systemctl list-timers --all --no-pager 2>/dev/null | awk 'NR>1 {print $(NF-1)}' | grep -v '^$' | sort -u | tr '\n' ' ' | cut -c1-600; echo
echo "== контейнеры"; (command -v docker >/dev/null && docker ps --format '{{.Names}} {{.Status}}' || echo "docker нет") 2>/dev/null | head
echo "== диск"; df -Pm / /var/data 2>/dev/null | awk 'NR>1 {printf "  %s: занято %d из %d МБ (%s)\n",$6,$3,$2,$5}' | sort -u
echo "  в памяти (tmpfs):"; df -Pm -t tmpfs 2>/dev/null | awk 'NR>1 && $3>0 {printf "    %s %d МБ\n",$6,$3}'
echo "== крупные файлы данных сервиса, МБ"; du -m /var/data/* 2>/dev/null | sort -rn | head -14 | sed 's/^/  /'
