#!/usr/bin/env bash
# Ключ для серверного регресс-прогона: список заданий (сиды) приходит в репозиторий только зашифрованным
# открытым ключом сервера; закрытый ключ лежит на сервере (/root/regtest/key.pem, только root) и наружу не выходит.
# Печатает открытый ключ — его публиковать можно. Повторный запуск ключ не меняет.
# Запуск: Actions → Server task → ops/regtest_keygen.sh (на VPS от root).
set -euo pipefail
install -d -o root -g root -m 700 /root/regtest
if [ ! -f /root/regtest/key.pem ]; then
  openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out /root/regtest/key.pem 2>/dev/null
  echo "ключ создан"
else
  echo "ключ уже был"
fi
chmod 600 /root/regtest/key.pem
install -d -o fgs -g fgs -m 750 /var/data/regtest
echo "== открытый ключ"
openssl pkey -in /root/regtest/key.pem -pubout
echo "== место на /var/data"; df -h /var/data | tail -1
