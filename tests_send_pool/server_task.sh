#!/usr/bin/env bash
# Безопасный запуск серверной задачи: ждёт, пока в Actions не останется незавершённых (общая группа: новая ждущая задача вытесняет прежнюю ждущую), запускает, ждёт конца, печатает журнал.
#   REF=en-send-pool tests_send_pool/server_task.sh ops/send_live_en_log.sh [ждать_секунд]
set -uo pipefail
REPO=z3dentalclinic-svg/semantic-agent-backend; SCRIPT=$1; WAIT=${2:-540}
for i in $(seq 1 40); do
  A=$(gh run list --repo $REPO --limit 15 --json status --jq '[.[] | select(.status != "completed")] | length' 2>/dev/null || echo "?")
  [ "$A" = "0" ] && break
  echo "в группе есть незавершённые задачи: $A — жду"; sleep 15
done
[ "$A" = "0" ] || { echo "очередь занята — не запускаю"; exit 2; }
LAST=$(gh run list --repo $REPO --workflow server.yml --limit 1 --json databaseId --jq '.[0].databaseId')
gh workflow run server.yml --repo $REPO --ref "${REF:-en-send-pool}" -f script="$SCRIPT" || exit 3
for i in $(seq 1 30); do
  sleep 2; ID=$(gh run list --repo $REPO --workflow server.yml --limit 1 --json databaseId --jq '.[0].databaseId')
  [ -n "$ID" ] && [ "$ID" != "$LAST" ] && break
done
echo "запуск $ID $SCRIPT $(date -u +%T)"; T0=$(date +%s)
while [ $(( $(date +%s) - T0 )) -lt "$WAIT" ]; do
  S=$(gh run view "$ID" --repo $REPO --json status,conclusion --jq '.status + " " + (.conclusion // "")' 2>/dev/null)
  case "$S" in completed*) break ;; esac; sleep 6
done
echo "итог: $S за $(( $(date +%s) - T0 )) с"
gh run view "$ID" --repo $REPO --log 2>/dev/null | sed -E 's/^[^\t]*\t[^\t]*\t(\xEF\xBB\xBF)?[0-9T:.\-]+Z ?//' | awk '/^IP машины GitHub:/ {p=1} p' | grep -v '^Post job cleanup' | awk '/^\[command\]\/usr\/bin\/git version/ {exit} {print}'
