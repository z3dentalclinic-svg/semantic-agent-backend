"""
l3_models_en.py — какие модели доступны ключам сервиса у каждого поставщика (для сверки L3 EN).

Запрашивает у поставщиков списки моделей. Печатает только идентификаторы моделей (это открытые названия).
Ключи берутся из окружения, передаются только в заголовках и на экран не выводятся. Ничего не меняет.

Запуск:  python -m parser.l3_models_en
"""

import os
import re
import sys

L3_MODELS_EN_BUILD = "l3_models_en_0.1"

PROVIDERS = [
    # имя, переменная с ключом, адрес списка, заголовки (функция от ключа), какие названия показывать
    ("OpenAI", "OPENAI_API_KEY", "https://api.openai.com/v1/models",
     lambda k: {"Authorization": f"Bearer {k}"}, r"^(gpt-6|gpt-5\.6|o\d)"),
    ("Anthropic", "ANTHROPIC_API_KEY", "https://api.anthropic.com/v1/models?limit=100",
     lambda k: {"x-api-key": k, "anthropic-version": "2023-06-01"}, r"^claude-(fable|mythos|opus|sonnet|haiku)-5"),
    ("Gemini", "GEMINI_API_KEY", "https://generativelanguage.googleapis.com/v1beta/models?pageSize=200",
     lambda k: {"x-goog-api-key": k}, r"gemini-(3\.[1-9]|4)"),
    ("DeepSeek", "DEEPSEEK_API_KEY", "https://api.deepseek.com/models",
     lambda k: {"Authorization": f"Bearer {k}"}, r"."),
    ("Groq", "GROQ_API_KEY", "https://api.groq.com/openai/v1/models",
     lambda k: {"Authorization": f"Bearer {k}"}, r"."),
    ("Together", "TOGETHER_API_KEY", "https://api.together.xyz/v1/models",
     lambda k: {"Authorization": f"Bearer {k}"},
     r"(?i)(gpt-oss|llama-4|llama-3\.3-70b|muse|qwen3|qwen-?4|kimi|deepseek|glm-|minimax|mistral-(large|medium)|hermes-5)"),
]


def main() -> int:
    import requests
    print(f"список моделей {L3_MODELS_EN_BUILD}")
    for name, env, url, headers, show in PROVIDERS:
        key = os.environ.get(env, "").strip()
        if not key:
            print(f"{name}: ключа {env} нет")
            continue
        try:
            r = requests.get(url, headers=headers(key), timeout=40)
        except requests.exceptions.RequestException as e:
            print(f"{name}: сеть — {type(e).__name__}")
            continue
        if r.status_code != 200:
            print(f"{name}: ответ {r.status_code}")
            continue
        try:
            data = r.json()
        except Exception:
            print(f"{name}: ответ не разобран")
            continue
        items = data.get("data") if isinstance(data, dict) else data
        if items is None and isinstance(data, dict):
            items = data.get("models")
        ids = []
        for it in items or []:
            if isinstance(it, dict):
                mid = str(it.get("id") or it.get("name") or "")
                ids.append(mid.replace("models/", ""))
        ids = sorted(set(i for i in ids if i))
        shown = [i for i in ids if re.search(show, i)]
        skip = r"(?i)(image|tts|audio|embed|whisper|transcri|realtime|live|vision-exp|guard|safeguard|rerank|moderation|veo|imagen|robotics|computer-use)"
        shown = [i for i in shown if not re.search(skip, i)]
        print(f"{name}: всего {len(ids)}, показано {len(shown)}: {', '.join(shown[:70])}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
