#!/usr/bin/env bash
# Какие ключи моделей заведены в настройках сервиса: печатает ТОЛЬКО имена переменных (значения не читаются и не выводятся).
# Ничего не меняет. Запуск: Actions → «Server task» → ветка en-prefilter → ops/env_key_names.sh
set -uo pipefail
for F in /opt/fgs/.env /opt/fgs/server.env; do
  [ -r "$F" ] || { echo "$F: нет файла"; continue; }
  # NAMES=$(grep -oE '^[A-Za-z0-9_]*(OPENAI|GPT|GEMINI|GOOGLE_AI|DEEPSEEK|ANTHROPIC|CLAUDE|OPENROUTER)[A-Za-z0-9_]*=' "$F" | tr -d '=' | sort -u | tr '\n' ' ')      # до 21.12.2026: без xAI (Grok) и других поставщиков
  NAMES=$(grep -oE '^[A-Za-z0-9_]*(OPENAI|GPT|GEMINI|GOOGLE_AI|DEEPSEEK|ANTHROPIC|CLAUDE|OPENROUTER|XAI|GROK|MISTRAL|TOGETHER|GROQ|QWEN|DASHSCOPE|MOONSHOT|KIMI)[A-Za-z0-9_]*=' "$F" | tr -d '=' | sort -u | tr '\n' ' ')
  echo "$(basename "$F"): ${NAMES:-ключей моделей нет}"
done
