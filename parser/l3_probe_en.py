"""
l3_probe_en.py — точечная проверка инструкции L3 EN с правилами (rules2) на пробных ключах.

Пробные ключи написаны вручную (ops/l3_en_probe.json) — это не данные парсинга. Для каждого сида сильная модель
пишет несколько справок (запрос справки L2.5), и каждая модель-судья отвечает по каждой справке отдельно:
так видно, зависит ли ответ от формулировки справки.

ПЛАТНЫЕ вызовы, но мелкие (несколько центов). Ничего не меняет, сервис не трогает. Ключи поставщиков — из окружения.

Запуск:  python -m parser.l3_probe_en --probe ops/l3_en_probe.json --models hydro:low,luna:low --cards 3
"""

import os
import re
import sys
import json
import argparse
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
L3_PROBE_EN_BUILD = "l3_probe_en_0.1"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe", default="ops/l3_en_probe.json")
    ap.add_argument("--models", default="hydro:low,luna:low")
    ap.add_argument("--cards", type=int, default=3, help="сколько справок написать на сид")
    ap.add_argument("--prompt", default="rules2")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args(argv)

    sys.path.insert(0, ROOT)
    from parser import l3_cmp_en as H
    l3 = H._load("l3_filter", os.path.join("filters", "l3_filter.py"))
    l25 = H._load("l2_5_filter_en", os.path.join("filters", "l2_5_filter_en.py"))
    probes = json.load(open(os.path.join(ROOT, a.probe), encoding="utf-8"))["probes"]
    models = [m.strip().split(":") for m in a.models.split(",")]
    print(f"проба {L3_PROBE_EN_BUILD}: сидов {len(probes)}, справок на сид {a.cards}, модели {a.models}, инструкция {a.prompt}", flush=True)
    if a.dry:
        for p in probes:
            print(p["seed"], len(p["keys"]))
        return 0

    total = 0.0
    for p in probes:
        seed, keys = p["seed"], p["keys"]
        slug = H.slug_of(seed)
        with ThreadPoolExecutor(max_workers=a.cards) as ex:
            cards = list(ex.map(lambda i: l25.make_seed_card(seed), range(a.cards)))
        total += sum(c.get("cost_usd", 0) or 0 for c in cards)
        for ci, c in enumerate(cards):
            print(f"#C{ci} {slug} {(c['text'] or '(нет: ' + c['error'] + ')').replace(chr(10), ' ¦ ')}", flush=True)
            print(f"#Q{ci} {slug} уточнения: {c.get('qualifiers') or 'нет'}", flush=True)
        batches = H.make_batches({seed: keys})

        def run(job):
            (name, level), ci = job
            m = H.MODELS[name]
            key = os.environ.get(H.KEY_ENV[m["p"]], "").strip()
            c = cards[ci]
            fixture = {slug: {"lines": c["text"].split("\n")[1:] if c.get("ok") else [], "qualifiers": c.get("qualifiers") or []}}
            by, cost = {}, 0.0
            for s, ks in batches:
                system, user = H.build_prompts(l3, a.prompt, s, ks, fixture)
                ans, err = None, ""
                for _attempt in range(3):
                    try:
                        text, u = H.CALLERS[m["p"]](m["p"], m["id"], key, system, user, level)
                        cost += (u.get("in", 0) * m["in"] + u.get("out", 0) * m["out"]) / 1e6
                        ans = H.parse_answer(text, len(ks))
                        if ans is not None:
                            break
                        err = "ответ не разобран"
                    except Exception as e:
                        err = H._clean(f"{type(e).__name__}: {e}")
                for i, k in enumerate(ks):
                    by[k] = "e" if ans is None else str(ans[i])
                if ans is None:
                    print(f"#E {name}:{level} справка {ci} {slug}: {err}", flush=True)
            return name, level, ci, "".join(by[k] for k in keys), cost

        jobs = [((n, l), ci) for (n, l) in models for ci in range(a.cards)]
        with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
            for name, level, ci, s, cost in ex.map(run, jobs):
                total += cost
                print(f"#R {name}:{level} справка{ci} {slug} {s}", flush=True)
    print(f"итого расход: ${total:.4f}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
