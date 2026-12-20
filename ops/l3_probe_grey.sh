#!/usr/bin/env bash
# Почему L3 не ответил в платном прогоне: один батч (20 ключей) из GREY задания JOB через L3 в окружении сервиса,
# без повторов. Печатается только ошибка — русские слова в ней замаскированы (журнал Actions публичный).
set -uo pipefail
TAG="rl3"
JOB="by-C06"
REGION="Беларусь"
W=$(mktemp -d /tmp/l3p-XXXXXX); chmod 755 "$W"; trap 'rm -rf "$W"' EXIT
cat > "$W/p.py" <<'PY'
import json, logging, os, re, sys
sys.path.insert(0, "/opt/fgs/app")
mask = lambda s: re.sub(r"[А-Яа-яЁё]{2,}", "«…»", str(s))
class H(logging.Handler):
    def emit(self, rec):
        if rec.levelno >= logging.WARNING:
            print("LOG", rec.levelname, mask(rec.getMessage())[:400])
logging.getLogger().addHandler(H()); logging.getLogger().setLevel(logging.INFO)
from filters import l3_filter as L
r = json.load(open(os.environ["F"], encoding="utf-8"))
grey = [k for k, v in r["dec"].items() if v[0] == "G"][:20]
print("ключей в батче:", len(grey), "модель:", L.DEFAULT_MODEL)
cfg = L.L3Config(); cfg.max_retries = 0; cfg.region = os.environ["REGION"]
spec = L.MODELS[cfg.model]; cfg.api_key = os.environ.get(spec["key_env"], "").strip()
try:
    up = L._build_user_prompt(cfg.region, cfg.language, r["seed"], grey)
    print("длина промпта:", len(L.SYSTEM_PROMPT) + len(up), "символов")
    resp, diag = L._call_llm(cfg, L.SYSTEM_PROMPT, up)
    print("ответ есть; finish:", diag.get("finish_reason"), "токены:", diag.get("prompt_tokens"), diag.get("completion_tokens"))
    labels = L._parse_labels(resp, len(grey))
    print("меток:", len(labels), "None:", sum(1 for x in labels if x is None))
    print("начало ответа (замаскировано):", mask(resp)[:300])
except Exception as e:
    print("ОШИБКА:", type(e).__name__, mask(e)[:600])
PY
chown -R fgs:fgs "$W"
systemd-run --wait --pipe --quiet --collect -p User=fgs -p Group=fgs -p EnvironmentFile=/opt/fgs/.env \
  -p WorkingDirectory=/opt/fgs/app -E F="/var/data/regtest/$TAG/$JOB.json" -E REGION="$REGION" \
  /opt/fgs/venv/bin/python -u "$W/p.py" 2>&1 | grep -vE "DIAG|SharedModel" | tail -40
