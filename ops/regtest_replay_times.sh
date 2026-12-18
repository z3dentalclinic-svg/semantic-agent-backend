#!/usr/bin/env bash
# Время повторов rpN (детерминированные фильтры) — сравнить скорость кода разных версий.
set -uo pipefail
for t in $(ls -d /var/data/regtest/rp* 2>/dev/null | sed 's#.*/##' | sort -V); do
  python3 -c "import json;d=json.load(open('/var/data/regtest/$t/_status.json'));print('$t', d.get('state'), 'заданий', d.get('done'), 'секунд', d.get('seconds'), 'код', d.get('deployed') or d.get('sha') or '')" 2>/dev/null
done
