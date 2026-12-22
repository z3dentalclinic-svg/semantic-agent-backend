"""
l3_brief_en.py — бриф (консилиум) моделей по одной задаче английской цепочки фильтров.

Задача Andrew от 22.12.2026: «давай сначала бриф устроим по всем моделям, а потом посмотрим, может, что ценное
всплывёт». Вопрос — как универсально отличать ключ «то же намерение, другое условие» («car hire no credit card» при
сиде «car hire no deposit», «emergency tyre fitting near me» при сиде «mobile tyre fitting near me») от ключа без
условия. Четыре попытки (вектора, равнозначные условия от автора справки, частота, строка в инструкции L3) задачу
не решили.

Что делает: один раз задаёт каждой модели один и тот же вопрос (ops/l3_en_brief.json) и печатает ответы.
ПЛАТНЫЕ вызовы (по одному на модель). Ничего не меняет и не удаляет, фильтры и сервис не трогает. Ключи поставщиков
берутся из окружения, передаются только в заголовках и на экран не выводятся. В вопросе нет ключей из прогонов —
только примеры, написанные вручную.

Запуск:  python -m parser.l3_brief_en --brief ops/l3_en_brief.json
"""
import os
import sys
import json
import time
import argparse
import importlib.util
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
L3_BRIEF_EN_BUILD = "l3_brief_en_0.1"
MAX_OUT = 8000               # предел ответа вместе с размышлением: потолок цены одного вызова
TIMEOUT = 300


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--brief", default="ops/l3_en_brief.json")
    ap.add_argument("--only", default=None, help="модели через запятую (astra,fable); пусто — все из файла")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args(argv)
    cmp = _load("l3_cmp_en_for_brief", os.path.join("parser", "l3_cmp_en.py"))
    cmp.MAX_OUT, cmp.TIMEOUT = MAX_OUT, TIMEOUT
    brief = json.load(open(a.brief if os.path.isabs(a.brief) else os.path.join(ROOT, a.brief), encoding="utf-8"))
    system, user = brief["system"], "\n".join(brief["user"])
    plan = [(n, l) for n, l in brief["models"] if not a.only or n in a.only.split(",")]
    assert all(n in cmp.MODELS and l in cmp.MODELS[n]["levels"] for n, l in plan), plan
    worst = sum(MAX_OUT * cmp.MODELS[n]["out"] / 1e6 for n, _ in plan)
    print(f"бриф {L3_BRIEF_EN_BUILD}: моделей {len(plan)}, вопрос {len(user)} знаков; предел ответа {MAX_OUT} токенов, "
          f"расход не больше ${worst:.2f}", flush=True)
    print("ключи поставщиков: " + ", ".join(f"{p} {'есть' if os.environ.get(e, '').strip() else 'нет'}" for p, e in cmp.KEY_ENV.items()), flush=True)
    if a.dry:
        print("модели: " + ", ".join(f"{n}:{l}" for n, l in plan))
        return 0

    def one(job):
        name, lvl = job
        m = cmp.MODELS[name]
        key = os.environ.get(cmp.KEY_ENV[m["p"]], "").strip()
        if not key:
            return name, lvl, None, {"err": "нет ключа поставщика"}
        t0, err = time.time(), ""
        for attempt in range(2):
            try:
                text, u = cmp.CALLERS[m["p"]](m["p"], m["id"], key, system, user, lvl)
                return name, lvl, text, {"sec": round(time.time() - t0, 1), "in": u["in"], "out": u["out"], "think": u["think"],
                                         "cost": round((u["in"] * m["in"] + u["out"] * m["out"]) / 1e6, 4), "served": u.get("served"), "err": ""}
            except Exception as e:
                err = cmp._clean(f"{type(e).__name__}: {e}")[:200]
                time.sleep(4)
        return name, lvl, None, {"sec": round(time.time() - t0, 1), "err": err}

    with ThreadPoolExecutor(max_workers=max(1, len(plan))) as ex:
        results = list(ex.map(one, plan))
    spent = 0.0
    for name, lvl, text, st in results:
        spent += st.get("cost") or 0.0
        print(f"#A {name}:{lvl} " + json.dumps(st, ensure_ascii=False), flush=True)
        for line in (text or "").splitlines():
            print(f"#T {name} | {line}", flush=True)
    print(f"итого: ответили {sum(1 for r in results if r[2])} из {len(results)}, расход ${spent:.4f}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
