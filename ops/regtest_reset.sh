#!/usr/bin/env bash
# Остановить полный прогон (TAG) сразу и убрать его итоги в сторону (для перезапуска на новом коде).
# Итоги не удаляются: папка переименовывается в <TAG>_aborted_<время>. Ответы в кабинете остаются.
set -uo pipefail
TAG=rs5
D=/var/data/regtest
systemctl stop regtest-$TAG 2>/dev/null; sleep 2
echo "служба: $(systemctl is-active regtest-$TAG 2>/dev/null || true)"
if [ -d "$D/$TAG" ]; then
  python3 -c "import json;d=json.load(open('$D/$TAG/status.json'));print('было готово:', d.get('done'), 'из', d.get('total'))" 2>/dev/null
  mv "$D/$TAG" "$D/${TAG}_aborted_$(date -u +%H%M%S)"
fi
ls -d $D/${TAG}* 2>/dev/null
