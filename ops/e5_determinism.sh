#!/usr/bin/env bash
# Проверка гипотезы: вектор слова у квантованной e5 зависит от того, с какими словами он считался в одном батче
# (динамическая int8-квантизация считает масштаб по всему батчу). Ничего не меняет.
set -uo pipefail
cat > /tmp/e5det.py <<'PY'
import sys; sys.path.insert(0, "/opt/fgs/app")
import numpy as np
from filters import e5_model as E
m = E.get_e5_model()
P = E._E5_PREFIX
def emb(words, batch_size=64):
    return [np.asarray(v, dtype="float64") for v in m.embed([P + w for w in words], batch_size=batch_size)]
def cos(a, b): return float(a @ b / (np.linalg.norm(a) * np.linalg.norm(b)))
target, anchor = "львов", "зуб"
alone_t, alone_a = emb([target])[0], emb([anchor])[0]
print(f"префикс e5: {P!r}; одно и то же слово дважды отдельно: max|dv| = {np.abs(emb([target])[0] - alone_t).max():.2e}")
batches = {
  "короткие слова": ["лев", "днепр", "киев", "цена"],
  "длинные слова": ["стоматологическая", "имплантологический", "металлокерамика", "ортодонтический"],
  "много слов": ["имплантация", "стоматология", "цена", "отзывы", "клиника", "врач", "лев", "днепр", "киев", "харьков"] * 3,
}
for name, others in batches.items():
    vt = emb([target] + others)[0]; va = emb([anchor] + others)[0]
    print(f"[{name}] {target}: max|dv| vs отдельно = {np.abs(vt - alone_t).max():.2e}; "
          f"cos({target},{anchor}) отдельно={cos(alone_t, alone_a):.4f} в батче={cos(vt, va):.4f}")
PY
chmod 644 /tmp/e5det.py
systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory=/opt/fgs/app \
  -p EnvironmentFile=-/opt/fgs/server.env -p EnvironmentFile=/opt/fgs/.env -E HOME=/opt/fgs/home \
  /opt/fgs/venv/bin/python /tmp/e5det.py 2>&1 | grep -v DIAG
rm -f /tmp/e5det.py
