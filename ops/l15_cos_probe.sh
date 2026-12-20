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
pairs = [("кондиционер", "установка"), ("цветок", "доставка"), ("айфон", "купить")]
cands = {"кондиционер": ["сплит", "система", "сплит система", "сплит-система", "сплитсистема", "мультисплит",
                         "кондей", "климатическая техника", "блок", "вентилятор", "обогреватель", "холодильник",
                         "внутренний блок", "инверторная система"],
         "цветок": ["букет", "роза", "цветочный букет", "доставка", "подарок"],
         "айфон": ["смартфон", "телефон", "apple iphone", "чехол"]}
for obj, act in pairs:
    eo, ea = emb(obj), emb(act)
    print(f"== объект «{obj}», действие «{act}»: cos(объект, действие) = {cos(eo, ea):.3f}")
    for c in cands[obj]:
        ec = emb(c)
        if ec is None:
            print(f"   {c}: нет вектора"); continue
        co, ca = cos(eo, ec), cos(ea, ec)
        print(f"   {c:24s} cos_obj={co:.3f} cos_act={ca:.3f} gap={co-ca:+.3f}  {'проходит порог' if co >= L.COS_OBJECT_HIGH and co-ca >= L.COS_GAP_MIN else ''}")
print("разбор «сплит»:", [(p.normal_form, str(p.tag)) for p in L._morph.parse("сплит")[:3]])
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=3G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | grep -vE "DIAG|SharedModel|^\[E5" | tail -40
