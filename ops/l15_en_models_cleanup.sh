#!/usr/bin/env bash
# Удаляет модели векторов, скачанные для сравнения 20.12.2026, из отдельной папки английских фильтров.
# Удаляется только /opt/fgs/prefilter_en/out/l15_vec/models_any. Модели сервиса (/var/data/models, /tmp/fastembed_cache)
# и посчитанные векторы (l15_vectors_*.npz) не трогаются. Сервис не трогается.
set -uo pipefail
DIR=/opt/fgs/prefilter_en/out/l15_vec/models_any
echo "сервис до: $(systemctl is-active fgs-backend || true); диск свободно: $(df -Pm /opt/fgs | awk 'NR==2 {print $4}') МБ"
if [ -d "$DIR" ]; then
  echo "удаляю $DIR: $(du -sm "$DIR" | cut -f1) МБ, моделей $(ls -1 "$DIR" | grep -c '^models--')"
  rm -rf -- "$DIR"
else
  echo "папки $DIR нет — удалять нечего"
fi
echo "осталось в папке фильтров: $(du -sh /opt/fgs/prefilter_en | cut -f1); модели сервиса на месте: $(ls -1 /var/data/models | grep -c '^models--') шт."
echo "сервис после: $(systemctl is-active fgs-backend || true); диск свободно: $(df -Pm /opt/fgs | awk 'NR==2 {print $4}') МБ"
