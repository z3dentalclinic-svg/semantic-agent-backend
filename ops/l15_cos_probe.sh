#!/usr/bin/env bash
# L1.5: косинусы E5 (модель сервиса) между словами — для разбора бага «сплит система» (объект сида «кондиционер»).
# Слова — мои, общие (не ключи прогонов). Только чтение, сервис не трогается.
set -uo pipefail
W=$(mktemp -d /tmp/l15c-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import sys, logging
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
from filters import l1_5_filter_v2 as L
from filters.e5_model import get_e5_word_embedding as emb, e5_cosine_sim as cos
print("backend:", getattr(L, "_ACTIVE_BACKEND", "?"), "COS_OBJECT_HIGH", L.COS_OBJECT_HIGH, "COS_GAP_MIN", L.COS_GAP_MIN)
deal = L._get_deal_pole_centroid()
eo, ea = emb("кондиционер"), emb("установка")
print("объект «кондиционер», действие «установка»; cos_deal — к центроиду сделки (купить, заказ, цена, покупка, продажа, стоимость)")
for c in ["сплит", "система", "сплит система", "мультисплит", "цена", "стоимость", "отзыв", "заказ", "монтаж", "замена",
          "ремонт", "чистка", "заправка", "мастер", "услуга", "фреон", "компрессор", "пульт", "вентиляция",
          "тепловой насос", "фирма", "магазин", "квартира", "дом", "офис", "инвертор", "кондей", "вентилятор",
          "холодильник", "видеонаблюдение", "окно", "котел"]:
    ec = emb(c)
    if ec is None:
        print(f"   {c}: нет вектора"); continue
    co, ca = cos(eo, ec), cos(ea, ec)
    cd = cos(deal, ec) if deal is not None else float("nan")
    hyp = L._count_hyponyms(c) if " " not in c else -1
    print(f"   {c:16s} obj={co:.3f} act={ca:.3f} gap={co-ca:+.3f} deal={cd:.3f} obj-deal={co-cd:+.3f} гипонимов RWN={hyp}")
print("разбор «сплит»:", [(p.normal_form, str(p.tag)) for p in L._morph.parse("сплит")[:3]])
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=3G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | grep -vE "DIAG|SharedModel|^\[E5" | tail -40
