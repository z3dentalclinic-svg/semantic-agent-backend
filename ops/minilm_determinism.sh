#!/usr/bin/env bash
# L2 (MiniLM, fastembed): зависит ли вектор фразы от соседей по пакету (как E5 в П16)? Фразы — мои, общие.
set -uo pipefail
W=$(mktemp -d /tmp/mld-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import sys, logging
sys.path.insert(0, "/opt/fgs/app"); logging.disable(logging.WARNING)
import numpy as np
from filters.shared_model import get_embedding_model
m = get_embedding_model()
probe = ["квартира в центре города", "снять жильё у моря", "дом с участком недорого"]
short = ["дом", "кв", "жильё"]
long_ = ["очень длинная фраза про продажу квартир в новостройках с отделкой и парковкой рядом с метро и школой"] * 5
def emb(lst):
    return [np.asarray(v, dtype=np.float64) for v in m.embed(lst)]
alone = [emb([p])[0] for p in probe]
with_short = emb(probe + short)[:3]
with_long = emb(long_ + probe)[5:]
big = emb(probe + ["слово %d" % i for i in range(300)])[:3]
for i, p in enumerate(probe):
    a = alone[i]
    for name, b in (("с короткими", with_short[i]), ("с длинными", with_long[i]), ("в пакете 303", big[i])):
        cos = float(np.dot(a, b) / np.linalg.norm(a) / np.linalg.norm(b))
        print(f"фраза {i}: {name}: max|Δ|={np.max(np.abs(a - b)):.2e} cos={cos:.8f}")
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p MemoryMax=3G -p WorkingDirectory=/opt/fgs/app /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | grep -vE "DIAG|SharedModel" | tail -20
