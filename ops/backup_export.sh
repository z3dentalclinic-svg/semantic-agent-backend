#!/usr/bin/env bash
# Выгрузка последнего бэкапа Render (/opt/fgs/backup/render-<дата>) наружу ЗАШИФРОВАННЫМ потоком.
# Шифрование age открытым ключом; расшифровать может только владелец закрытого ключа (он не в репозитории).
# stdout — только зашифрованные данные (их забирает workflow backup-export.yml), весь журнал — в stderr.
set -euo pipefail
RECIPIENT="age1cls0k0hrhflcq44m3ldsfdxrs223nz7m02cv3maw6m9wcefdgftqxk3qg7"
BK=$(ls -d /opt/fgs/backup/render-20* | sort | tail -1)
command -v age >/dev/null || { apt-get install -y -q age >&2; }
echo "бэкап: $BK ($(du -sh "$BK" | cut -f1))" >&2
echo "sha256 архива .tar.gz (до шифрования):" >&2
tar -C /opt/fgs/backup -cf - "$(basename "$BK")" | gzip -1 | tee >(sha256sum | sed 's/-$/архив/' >&2) | age -r "$RECIPIENT"
