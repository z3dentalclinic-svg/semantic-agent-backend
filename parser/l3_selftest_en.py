"""l3_selftest_en.py — самопроверка фильтра L3 EN (filters/l3_filter_en.py) без сети: вызовы моделей подменены.

Запуск:  python -m parser.l3_selftest_en
"""
import importlib.util
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main() -> int:
    L = _load("l3_filter_en", os.path.join("filters", "l3_filter_en.py"))
    ok = bad = 0

    def check(name, cond):
        nonlocal ok, bad
        if cond:
            ok += 1
        else:
            bad += 1
            print("НЕ ПРОШЛО:", name)

    frozen = json.load(open(os.path.join(ROOT, "ops", "l3_en_prompt_frozen_2026-12-22.json"), encoding="utf-8"))
    check("инструкция слово в слово как в сохранённом файле", "\n".join(frozen["system"]) == L.SYSTEM_PROMPT_RULES2)
    check("по умолчанию работает rules2", L.L3ConfigEN().prompt == "rules2" and L.PROMPTS["rules2"] == L.SYSTEM_PROMPT_RULES2)
    ex = "\n".join(frozen["user_message"]["example"])
    card = {"ok": True, "text": "Справка о SEED:\n" + "\n".join(frozen["user_message"]["example"][4:7]), "qualifiers": ["mobile"]}
    got = L.build_user_prompt("mobile tyre fitting near me", ["mobile tyre fitting dublin", "tyre fitting jobs"], card, ["mobile"])
    check("сообщение как в сохранённом образце", got == ex)
    check("справка списком строк", L.card_lines({"lines": ["а", "б", "в"]}) == ["а", "б", "в"])
    check("строка уточнений с заменами", L.qualifier_line(["no deposit"], {"no deposit": ["no credit card", "without credit card"]})
          == "no deposit (то же: no credit card, without credit card)")
    check("строка уточнений без замен", L.qualifier_line(["women s", "running"], {}) == "women s, running")
    check("нет уточнений — нет строки", L.QUAL_HEAD not in L.build_user_prompt("s", ["a"], card, []))
    check("разбор ответа", L.parse_answer("1,0, 1", 3) == [1, 0, 1] and L.parse_answer("1,0", 3) is None
          and L.parse_answer("Вот ответ модели: 1,0,1", 3) is None and L.parse_answer("10,1,0", 3) is None)

    calls = []

    def fake(model, key, system, user, level, timeout):
        keys = [ln.split(". ", 1)[1] for ln in user.splitlines() if ln[:1].isdigit() and ". " in ln]
        calls.append((model, key, level, len(keys), system == L.SYSTEM_PROMPT_RULES2, user))
        if any("broken" in k for k in keys) and model.startswith("gemini"):
            return "не знаю", {"in": 10, "out": 1, "think": 0}
        return ",".join("0" if ("junk" in k or "dead" in k) else "1" for k in keys), {"in": 1000, "out": 100, "think": 60}

    L._call_gemini = L._call_openai = fake
    L.time.sleep = lambda s: None
    os.environ["GEMINI_API_KEY"], os.environ["OPENAI_API_KEY"] = "g-test", "o-test"
    res = {"keywords": ["kept"], "keywords_grey": [f"key {i}" for i in range(30)] + ["junk one", {"keyword": "junk two"}],
           "seed_qualifier_replacements": {"mobile": ["at home"]}}
    r = L.apply_l3_filter_en(res, "seed x", card=card)
    check("оставленные становятся валидом", len(r["keywords"]) == 31 and "key 7" in r["keywords"] and r["keywords_grey"] == [])
    check("удалённые — в anchors с пометкой", sorted(a["keyword"] for a in r["anchors"]) == ["junk one", "junk two"]
          and all(a["anchor_reason"] == "L3_TRASH" for a in r["anchors"]))
    check("пачки по 20", sorted(c[3] for c in calls) == [12, 20])
    check("модель, уровень, ключ и инструкция", all(c[0] == "gemini-4-hydrogen" and c[1] == "g-test" and c[2] == "low" and c[4] for c in calls))
    check("замены из результата попали в сообщение", all("Уточнения сида: mobile (то же: at home)" in c[5] for c in calls))
    check("расход посчитан", abs(r["l3_stats"]["cost_usd"] - 2 * (1000 * 1.5 + 100 * 7.5) / 1e6) < 1e-9)
    calls.clear()
    r = L.apply_l3_filter_en({"keywords_grey": ["broken a", "fine b"]}, "seed x", card=card)
    check("сбой основной модели — запасная", len(r["keywords"]) == 2 and r["l3_stats"]["fallback_batches"] == 1
          and calls[-1][0] == "gpt-6.1-terra" and calls[-1][2] == "medium")
    r = L.apply_l3_filter_en({"keywords_grey": ["broken a", "fine b"]}, "seed x", card=card, config=L.L3ConfigEN(fallback_spec="", max_retries=1))
    check("нет ответа — ключ остаётся спорным", r["keywords_grey"] == ["broken a", "fine b"] and r["keywords"] == []
          and r["l3_stats"]["failed_batches"] == 1)
    calls.clear()
    L.apply_l3_filter_en({"keywords_grey": ["a b"]}, "seed x", config=L.L3ConfigEN(model_spec="gpt-6-luna:low"))
    check("модель меняется одной настройкой", calls[0][0] == "gpt-6-luna" and calls[0][1] == "o-test")
    os.environ["GEMINI_API_KEY"] = os.environ["OPENAI_API_KEY"] = ""
    r = L.apply_l3_filter_en({"keywords_grey": ["a b"]}, "seed x")
    check("нет ключей — фильтр пропущен", r["keywords_grey"] == ["a b"] and r["l3_stats"]["error"] == "no_api_key")
    r = L.apply_l3_filter_en({"keywords_grey": []}, "seed x")
    check("пустой вход", r["keywords_grey"] == [] and r["l3_stats"]["l3_valid"] == 0)
    print(f"самопроверка L3 EN {L.L3_EN_BUILD}: пройдено {ok} из {ok + bad}")
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
