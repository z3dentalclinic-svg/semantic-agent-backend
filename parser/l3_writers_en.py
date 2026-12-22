"""
l3_writers_en.py — сверка моделей как авторов справки о сиде: кто пишет справку лучше.

Задача (Andrew, 22.12.2026): перед тем как менять правила, проверить, какая модель пишет справку о сиде лучше всех.
Запрос справки (CARD_SYSTEM_RU из filters/l2_5_filter_en.py) и инструкция судьи (вторая редакция правил, rules2)
НЕ меняются — меняется только модель-автор. Каждая модель-автор пишет несколько справок на сид; по каждой справке
судьи (модели L3) отвечают на одни и те же ключи. Так видно:
  • выходит ли у автора правильная граница «то же самое / другое» (пробные ключи с ожиданием 1 / 0);
  • одинакова ли она от справки к справке (устойчивость);
  • не ломает ли справка автора остальное (размеченный датасет спорных ключей, по желанию);
  • сколько секунд и центов стоит одна справка.

Наборы ключей:
  --probe  пробные ключи, написанные вручную (ops/l3_en_writers_probe.json) — это не данные парсинга;
  --want   размеченный датасет спорных ключей (ops/l3_en_want.json): ключи берутся из готовых результатов
           цепочки на сервере по отпечаткам, на экран НЕ выводятся (только строки ответов 1/0).

ПЛАТНЫЕ вызовы. Расход ограничен потолком --budget. Ничего не удаляет и не меняет, сервис не трогает.
Ключи поставщиков — из окружения, на экран не выводятся.

Строки вывода:
  #C  автор sN сид {справка: три строки, уточнения, секунды, цена, отклонения формата}
  #R  судья автор sN сид <ответы 1/0/e по пробным ключам, в порядке файла>
  #D  судья автор sN сид <ответы 1/0/e по ключам датасета, по алфавиту>
  #J  судья автор sN {время, цена}
  #W  автор {итог по справкам}

Запуск:  python -m parser.l3_writers_en --writers g38:medium,opus:low --samples 2 --judges hydro:low,luna:low
"""

import os
import re
import sys
import json
import time
import argparse
import threading
import statistics
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
L3_WRITERS_EN_BUILD = "l3_writers_en_0.3"      # 0.3: --judges "" — только справки, без судей
# L3_WRITERS_EN_BUILD = "l3_writers_en_0.2"      # 0.2: --first-sample (дописать справки к прошлому запуску)
CARD_PREFIXES = ("что ищет человек:", "то же самое:", "другое:")
CARD_WORD_LIMIT = 60


def _strip_marks(line: str) -> str:
    """Убирает оформление, которое модель могла добавить к строке (звёздочки, решётки, нумерацию, тире)."""
    s = line.strip()
    s = re.sub(r"^(?:[#>*\-–—•]+\s*|\d+[.)]\s*)+", "", s)
    return s.replace("**", "").replace("__", "").strip()


def parse_card(l25, seed: str, text: str) -> dict:
    """Ответ автора → справка. Разбор тот же, что в make_seed_card (первые три строки без строки «Уточнения»),
    но оформление строк снимается; отклонения от формата записываются в "fmt"."""
    raw = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    clean = [_strip_marks(ln) for ln in raw]
    clean = [ln for ln in clean if ln]
    is_qual = lambda ln: ln.lower().startswith(l25.CARD_QUAL_PREFIX.lower())
    lines = [ln for ln in clean if not is_qual(ln)][:3]
    qline = next((ln for ln in clean if is_qual(ln)), None)
    quals, dropped = l25._parse_qualifiers(qline, seed)
    fmt = []
    if raw != clean:
        fmt.append("оформление")
    if len(clean) != 4:
        fmt.append(f"строк {len(clean)}")
    if qline is None:
        fmt.append("нет строки уточнений")
    if len(lines) == 3 and not all(ln.lower().startswith(p) for ln, p in zip(lines, CARD_PREFIXES)):
        fmt.append("заголовки строк")
    words = sum(len(ln.split()) for ln in lines)
    if words > CARD_WORD_LIMIT:
        fmt.append(f"слов {words}")
    return {"ok": len(lines) == 3, "lines": lines, "qualifiers": quals, "dropped": dropped, "fmt": fmt, "words": words}


def write_card(H, l25, name: str, level: str, seed: str, retries: int = 1) -> dict:
    """Одна справка от модели-автора. Исключений не бросает."""
    m = H.MODELS[name]
    key = os.environ.get(H.KEY_ENV[m["p"]], "").strip()
    user = f'Регион поиска: {l25.REGION_RU}\nЯзык поиска: {l25.LANGUAGE_RU}\nSEED: "{seed}"'
    card = {"ok": False, "lines": [], "qualifiers": [], "dropped": [], "fmt": [], "words": 0,
            "sec": 0.0, "cost": 0.0, "in": 0, "out": 0, "think": 0, "err": ""}
    if not key:
        card["err"] = "нет ключа поставщика"
        return card
    for attempt in range(retries + 1):
        t0 = time.time()
        try:
            # if m["id"] == l25.CARD_MODEL and level == l25.CARD_THINKING:        (до фильтра 0.6: автором был Gemini 3.8 Flash)
            if m["p"] == "gemini" and m["id"] == "gemini-3.8-flash" and level == "medium":
                # прежний автор (до фильтра 0.6) — тем же вызовом, каким его делал фильтр
                text, d = l25._call_gemini(key, l25.CARD_SYSTEM_RU, user, H.TIMEOUT, level, model=m["id"])
                u = {"in": int(d.get("prompt_tokens") or 0), "think": int(d.get("thinking_tokens") or 0),
                     "out": int(d.get("output_tokens") or 0) + int(d.get("thinking_tokens") or 0)}
            else:
                text, u = H.CALLERS[m["p"]](m["p"], m["id"], key, l25.CARD_SYSTEM_RU, user, level)
            sec = time.time() - t0
            card.update(parse_card(l25, seed, text))
            card.update({"sec": round(sec, 1), "in": u.get("in", 0), "out": u.get("out", 0), "think": u.get("think", 0),
                         "cost": card["cost"] + (u.get("in", 0) * m["in"] + u.get("out", 0) * m["out"]) / 1e6})
            if card["ok"]:
                card["err"] = ""
                return card
            card["err"] = "короткий ответ"
        except H.RateLimited as e:
            card["err"] = H._clean(str(e))
            time.sleep(min(40.0, (getattr(e, "wait", 0) or 0) + 2.0 * (attempt + 1)))
        except Exception as e:
            card["err"] = H._clean(f"{type(e).__name__}: {e}")
            time.sleep(1.5 * (attempt + 1))
    return card


def load_probe(path: str):
    """→ ({сид: [ключи в порядке файла]}, {сид: [(ожидание, группа)]})."""
    probes = json.load(open(path if os.path.isabs(path) else os.path.join(ROOT, path), encoding="utf-8"))["probes"]
    data, meta = {}, {}
    for p in probes:
        data[p["seed"]] = [k for k, _, _ in p["keys"]]
        meta[p["seed"]] = [(e, g) for _, e, g in p["keys"]]
    return data, meta


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe", default="ops/l3_en_writers_probe.json", help="пробные ключи; пусто — без них")
    ap.add_argument("--want", default="", help="датасет по отпечаткам (ops/l3_en_want.json); пусто — без него")
    ap.add_argument("--out-base", default="/opt/fgs/prefilter_en/out")
    ap.add_argument("--writers", required=True, help="авторы справки через запятую: g38:medium,opus:low")
    ap.add_argument("--samples", type=int, default=2, help="сколько справок на сид пишет каждый автор")
    ap.add_argument("--first-sample", type=int, default=0, help="номер первой справки (2 — дописать третью и четвёртую)")
    ap.add_argument("--judges", default="hydro:low,luna:low", help="судьи (модели L3) через запятую")
    ap.add_argument("--prompt", default="rules2", help="инструкция судьи (вариант из l3_cmp_en)")
    ap.add_argument("--cards-in", default="", help="готовые справки прошлого запуска — не писать заново")
    ap.add_argument("--budget", type=float, default=2.0, help="потолок расхода на запуск, $")
    ap.add_argument("--max-seconds", type=int, default=360, help="после этого времени новые вызовы не начинаются")
    ap.add_argument("--call-timeout", type=int, default=100, help="предел ожидания одного ответа, с")
    ap.add_argument("--card-threads", type=int, default=12, help="справок одновременно у одного автора")
    ap.add_argument("--judge-threads", type=int, default=6, help="вариантов «автор × справка» одновременно у одного судьи")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args(argv)

    sys.path.insert(0, ROOT)
    from parser import l3_cmp_en as H
    l3 = H._load("l3_filter", os.path.join("filters", "l3_filter.py"))
    l25 = H._load("l2_5_filter_en", os.path.join("filters", "l2_5_filter_en.py"))
    H.TIMEOUT = a.call_timeout       # короткий предел ожидания ответа: запуск на сервере не должен идти дольше 7 минут

    def pair(s):
        n, _, lv = s.strip().partition(":")
        assert n in H.MODELS and lv in H.MODELS[n]["levels"], s
        return n, lv

    writers = [pair(w) for w in a.writers.split(",") if w.strip()]
    judges = [pair(j) for j in a.judges.split(",") if j.strip()]
    probe, _meta = load_probe(a.probe) if a.probe else ({}, {})
    dataset = H.load_dataset(a.out_base, a.want) if (a.want and not a.dry) else {}
    seeds = list(dict.fromkeys(list(probe) + list(dataset)))
    slug = {s: H.slug_of(s) for s in seeds}
    assert len(set(slug.values())) == len(seeds), "совпали имена сидов"
    ready = {}
    if a.cards_in:
        ready = json.load(open(a.cards_in if os.path.isabs(a.cards_in) else os.path.join(ROOT, a.cards_in), encoding="utf-8"))["cards"]
    import hashlib
    print(f"сверка авторов справки {L3_WRITERS_EN_BUILD}: авторов {len(writers)}, справок на сид {a.samples}, сидов {len(seeds)} "
          f"(пробных {len(probe)}, из датасета {len(dataset)}), судьи {a.judges}, инструкция судьи {a.prompt}, потолок ${a.budget}", flush=True)
    print(f"запрос справки: {hashlib.sha256(l25.CARD_SYSTEM_RU.encode('utf-8')).hexdigest()[:12]} ({l25.L25_EN_BUILD}); "
          f"ключей пробных {sum(len(v) for v in probe.values())}, из датасета {sum(len(v) for v in dataset.values())}", flush=True)
    print("ключи поставщиков: " + ", ".join(f"{p} {'есть' if os.environ.get(e, '').strip() else 'нет'}" for p, e in H.KEY_ENV.items()), flush=True)
    if a.dry:
        for s in seeds:
            print(slug[s], len(probe.get(s, [])))
        return 0

    sample_ids = list(range(a.first_sample, a.first_sample + a.samples))
    state = {"spent": 0.0, "lock": threading.Lock(), "t0": time.time()}
    out_lock = threading.Lock()

    def say(line):
        with out_lock:
            print(line, flush=True)

    def stop_reason():
        with state["lock"]:
            if state["spent"] >= a.budget:
                return "исчерпан потолок запуска"
        if time.time() - state["t0"] > a.max_seconds:
            return "вышло время запуска"
        return ""

    def spend(x):
        with state["lock"]:
            state["spent"] += x or 0.0

    # ── 1. Справки: у каждого автора своя очередь, авторы идут одновременно ─────────────────────────────────────
    cards = {}          # (автор, уровень, номер) → {сид: справка}

    def writer_lane(w):
        name, level = w
        tag = f"{name}:{level}"
        jobs = [(si, s) for si in sample_ids for s in seeds]

        def one(job):
            si, s = job
            old = ((ready.get(tag) or {}).get(str(si)) or {}).get(slug[s])
            if old:
                c = {"ok": True, "lines": old["lines"], "qualifiers": old.get("qualifiers") or [], "dropped": [], "fmt": [],
                     "words": sum(len(x.split()) for x in old["lines"]), "sec": 0.0, "cost": 0.0, "in": 0, "out": 0, "think": 0,
                     "err": "", "reused": True}
            else:
                why = stop_reason()
                if why:
                    c = {"ok": False, "lines": [], "qualifiers": [], "err": "не написана: " + why, "sec": 0.0, "cost": 0.0}
                else:
                    c = write_card(H, l25, name, level, s)
                    spend(c.get("cost", 0.0))
            say(f"#C {tag} s{si} {slug[s]} " + json.dumps(
                {"lines": c.get("lines"), "qualifiers": c.get("qualifiers"), "dropped": c.get("dropped") or [],
                 "fmt": c.get("fmt") or [], "words": c.get("words", 0), "sec": c.get("sec"), "cost": round(c.get("cost", 0.0), 5),
                 "in": c.get("in", 0), "out": c.get("out", 0), "think": c.get("think", 0), "err": c.get("err", ""),
                 "reused": bool(c.get("reused"))}, ensure_ascii=False))
            return si, s, c

        with ThreadPoolExecutor(max_workers=a.card_threads) as ex:
            res = list(ex.map(one, jobs))
        for si, s, c in res:
            cards.setdefault((name, level, si), {})[s] = c
        fresh = [c for _, _, c in res if c.get("ok") and not c.get("reused")]
        secs = sorted(c["sec"] for c in fresh)
        say(f"#W {tag} " + json.dumps({
            "cards": len(res), "ok": sum(1 for _, _, c in res if c.get("ok")), "fresh": len(fresh),
            "sec_med": round(statistics.median(secs), 1) if secs else None, "sec_max": secs[-1] if secs else None,
            "cost_card": round(sum(c["cost"] for c in fresh) / len(fresh), 5) if fresh else None,
            "out_med": int(statistics.median([c["out"] for c in fresh])) if fresh else None,
            "think_med": int(statistics.median([c["think"] for c in fresh])) if fresh else None,
            "fmt_bad": sum(1 for c in fresh if c.get("fmt")), "cost": round(sum(c.get("cost", 0.0) for _, _, c in res), 4)},
            ensure_ascii=False))

    with ThreadPoolExecutor(max_workers=len(writers)) as ex:
        list(ex.map(writer_lane, writers))
    say(f"справки готовы: {time.time() - state['t0']:.0f} с, расход ${state['spent']:.3f}")

    # ── 2. Судьи: по каждой справке каждого автора — те же ключи ────────────────────────────────────────────────
    data = {}
    for s in seeds:
        data[s] = list(probe.get(s, [])) + [k for k in dataset.get(s, []) if k not in set(probe.get(s, []))]
    batches = H.make_batches(data)

    def judge_lane(j):
        jname, jlevel = j
        m = H.MODELS[jname]
        key = os.environ.get(H.KEY_ENV[m["p"]], "").strip()
        jobs = [(w, si) for w in writers for si in sample_ids]

        def one(job):
            (wname, wlevel), si = job
            tag = f"{jname}:{jlevel} {wname}:{wlevel} s{si}"
            cs = cards.get((wname, wlevel, si)) or {}
            why = stop_reason()
            if why:
                say(f"#J {tag} " + json.dumps({"status": "не запущен: " + why}, ensure_ascii=False))
                return
            use = [(s, ks) for s, ks in batches if (cs.get(s) or {}).get("ok")]
            fixture = {slug[s]: {"lines": cs[s]["lines"], "qualifiers": cs[s]["qualifiers"]} for s in seeds if (cs.get(s) or {}).get("ok")}
            res, wall = H.run_batches(l3, m, jlevel, key, use, threads=len(use) or 1, max_retries=3, pv=(a.prompt, fixture, None))
            cost = sum((x["u"].get("in", 0) * m["in"] + x["u"].get("out", 0) * m["out"]) / 1e6 for x in res)
            spend(cost)
            by = {}
            for (s, ks), x in zip(use, res):
                for i, k in enumerate(ks):
                    by[(s, k)] = "e" if x["ans"] is None else str(x["ans"][i])
            with out_lock:
                for s in seeds:
                    if s in probe:
                        print(f"#R {tag} {slug[s]} {''.join(by.get((s, k), 'e') for k in probe[s])}", flush=True)
                    if s in dataset:
                        print(f"#D {tag} {slug[s]} {''.join(by.get((s, k), 'e') for k in dataset[s])}", flush=True)
                errs = [x["err"] for x in res if x["ans"] is None]
                print(f"#J {tag} " + json.dumps({"status": "ok", "wall": round(wall, 1), "cost": round(cost, 4), "batches": len(use),
                                                 "no_card": len(batches) - len(use), "failed": len(errs),
                                                 "err": errs[0] if errs else ""}, ensure_ascii=False), flush=True)

        with ThreadPoolExecutor(max_workers=a.judge_threads) as ex:
            list(ex.map(one, jobs))

    if judges:
        with ThreadPoolExecutor(max_workers=len(judges)) as ex:
            list(ex.map(judge_lane, judges))
    print(f"итого: {time.time() - state['t0']:.0f} с, расход запуска ${state['spent']:.3f}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
