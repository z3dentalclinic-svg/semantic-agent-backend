#!/usr/bin/env bash
# 10 прогонов ОАЭ (Andrew 23.12: «прогони с 10 сидов … сто дубай, авторемонт и прочее с этой темой»). Раннер тот же,
# что у регресс-прогонов (/var/data/regtest/runner.py): light-search → apply-filters со всей цепочкой (L3 gpt-5.6-sol
# medium, планировщик Google) → кластеры. Страна ae, метка ae1, прогоны владельца «ae1-ae-NN» в кабинете.
# Платно: около $0.5–1.5. Ход и итоги: ops/ae_runs_status.sh; остановка после текущего: touch /var/data/regtest/ae1/STOP.
set -euo pipefail
TAG=ae1
OUT=/var/data/regtest/$TAG
if systemctl is-active --quiet regtest-$TAG; then echo "уже идёт"; cat "$OUT/status.json" 2>/dev/null; exit 0; fi
for u in regtest-rs5 regtest-replay; do
  if systemctl is-active --quiet "$u"; then echo "идёт $u — не запускаю"; exit 0; fi
done
[ -f /var/data/regtest/runner.py ] || { echo "нет раннера /var/data/regtest/runner.py"; exit 1; }
grep -m1 '^BUILD' /var/data/regtest/runner.py
install -d -o fgs -g fgs -m 750 /var/data/regtest "$OUT"
cat > "$OUT/jobs.json" <<'JOBS_EOF'
[{"id": "ae-01", "seed": "сто дубай", "cc": "ae"},
 {"id": "ae-02", "seed": "автосервис дубай", "cc": "ae"},
 {"id": "ae-03", "seed": "ремонт авто в дубае", "cc": "ae"},
 {"id": "ae-04", "seed": "ремонт акпп дубай", "cc": "ae"},
 {"id": "ae-05", "seed": "шиномонтаж дубай", "cc": "ae"},
 {"id": "ae-06", "seed": "кузовной ремонт дубай", "cc": "ae"},
 {"id": "ae-07", "seed": "покраска авто дубай", "cc": "ae"},
 {"id": "ae-08", "seed": "замена масла дубай", "cc": "ae"},
 {"id": "ae-09", "seed": "автоэлектрик дубай", "cc": "ae"},
 {"id": "ae-10", "seed": "ремонт bmw дубай", "cc": "ae"}]
JOBS_EOF
python3 -c "import json,sys; print('заданий:', len(json.load(open(sys.argv[1], encoding='utf-8'))))" "$OUT/jobs.json"
chown fgs:fgs "$OUT/jobs.json"; chmod 600 "$OUT/jobs.json"; rm -f "$OUT/STOP"
systemd-run --unit=regtest-$TAG --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p Environment=REGTEST_TAG=$TAG -p Environment=REGTEST_LIGHT=0 \
  -p StandardOutput=append:$OUT/runner.out -p StandardError=append:$OUT/runner.out \
  /opt/fgs/venv/bin/python -u /var/data/regtest/runner.py "$OUT"
sleep 5
systemctl status regtest-$TAG --no-pager | head -4
tail -n 3 "$OUT/progress.log" 2>/dev/null || true; tail -n 3 "$OUT/runner.out" 2>/dev/null || true
