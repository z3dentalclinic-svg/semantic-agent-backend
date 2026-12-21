#!/usr/bin/env bash
# Пакеты L3 без ответа в журнале fgs-backend за окно SINCE..UNTIL (ничего не меняет).
# Печатает только служебные строки L3: пакеты с ERROR > 0, сбои попыток, несовпадение числа меток,
# и счётчик finish_reason по всем пакетам. Кириллица и текст в кавычках скрыты, строки key_len не печатаются.
set -uo pipefail
SINCE="2026-12-21 00:00:00"
UNTIL="2026-12-21 00:40:00"
echo "сервер: $(date -u '+%F %T UTC'), часовой пояс: $(timedatectl show -p Timezone --value 2>/dev/null || cat /etc/timezone 2>/dev/null)"
J=$(mktemp)
journalctl -u fgs-backend --since "$SINCE" --until "$UNTIL" --no-pager -o short-iso 2>/dev/null | grep -a "\[L3" | grep -av "key_len" > "$J"
echo "строк L3 в окне: $(wc -l < "$J")"
mask() {
  /usr/bin/python3 -c '
import re, sys
for l in sys.stdin:
    l = re.sub(r"[«\"\x27][^»\"\x27]{0,300}[»\"\x27]", "«…»", l.rstrip("\n"))
    print(re.sub(r"[А-Яа-яЁё]{3,}", "…", l)[:240])
'
}
echo "--- пакеты с ERROR > 0"
grep -aE "ERROR: [1-9]" "$J" | mask | tail -20
echo "--- сбои попыток / FAILED / несовпадение числа меток"
grep -aiE "attempt [0-9]+/[0-9]+ failed|FAILED after|Expected [0-9]+ labels" "$J" | mask | tail -30
echo "--- finish_reason по пакетам"
grep -aoE "finish=[A-Za-z_.]+" "$J" | sort | uniq -c
echo "--- DIAG пакетов, где finish не STOP"
grep -a "L3-DIAG" "$J" | grep -av "finish=STOP" | grep -av "finish=FinishReason.STOP" | mask | tail -20
rm -f "$J"
