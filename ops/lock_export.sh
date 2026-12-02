#!/usr/bin/env bash
# Печатает точный список установленных на сервере пакетов (имя==версия) — источник для requirements.lock.
set -euo pipefail
/opt/fgs/venv/bin/python -c 'import importlib.metadata as m; print("\n".join(sorted({f"{d.name}=={d.version}" for d in m.distributions()}, key=str.lower)))' | sed 's/^/PKG /'
/opt/fgs/venv/bin/pip check
