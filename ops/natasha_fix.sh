#!/usr/bin/env bash
# Чинит Natasha на сервере: MorphVocab (внутри — pymorphy2) требует pkg_resources,
# который убран из setuptools начиная с 82.0. Ставим setuptools 81.0.0 — последнюю версию с pkg_resources.
# На Render стоит 84.2.1 — там Natasha не стартует; Render этим скриптом не затрагивается.
# Запуск: Actions → Server task → ops/natasha_fix.sh (на VPS от root).
set -euo pipefail
VENV=/opt/fgs/venv
SERVICE=fgs-backend
log() { echo "[$(date -u '+%T')] $*"; }

log "до: $($VENV/bin/pip show setuptools 2>/dev/null | grep ^Version)"
$VENV/bin/pip install --quiet "setuptools==81.0.0"
log "после: $($VENV/bin/pip show setuptools | grep ^Version)"
$VENV/bin/pip check

log "проверка Natasha целиком (как инициализация в main.py + нормализация LOC, как в гео-блоке)"
cat > /tmp/natasha_check.py <<'PY'
import warnings; warnings.filterwarnings("ignore")
import pkg_resources  # noqa: F401
from natasha import Segmenter, MorphVocab, NewsEmbedding, NewsNERTagger, Doc
seg, mv = Segmenter(), MorphVocab()
ner = NewsNERTagger(NewsEmbedding())
for q in ["доставка цветов в киеве", "ремонт пылесосов днепр", "имплантация зубов во львове", "купить айфон 16 в харькове"]:
    d = Doc(q); d.segment(seg); d.tag_ner(ner)
    locs = []
    for s in d.spans:
        s.normalize(mv); locs.append(f"{s.text}->{s.normal}/{s.type}")
    print(f"  {q!r}: {locs or 'нет сущностей'}")
print("MorphVocab: lemma('пылесосов') =", mv.lemmatize("пылесосов", "NOUN", {}))
print("NATASHA OK")
PY
chmod 644 /tmp/natasha_check.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -E HOME=/opt/fgs/home $VENV/bin/python /tmp/natasha_check.py
rm -f /tmp/natasha_check.py

log "перезапуск сервиса"
MEM_BEFORE=$(systemctl show $SERVICE -p MemoryCurrent --value)
START=$(date '+%F %T')
systemctl restart $SERVICE
waited=0
until curl -fs -o /dev/null http://127.0.0.1:8000/; do
  sleep 5; waited=$((waited + 5)); [ $waited -lt 300 ] || { journalctl -u $SERVICE -n 60 --no-pager; exit 1; }
done
sleep 15
echo "сервис ответил через ${waited} с; память сервиса: до $((MEM_BEFORE/1048576)) МБ, после старта $(( $(systemctl show $SERVICE -p MemoryCurrent --value)/1048576 )) МБ"
echo "--- Natasha в журнале запуска ---"
journalctl -u $SERVICE --since "$START" --no-pager | grep -i natasha || echo "(строк про Natasha нет)"
