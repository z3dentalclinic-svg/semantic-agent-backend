"""
map_brief_en.py — бриф двум сильным моделям по двум самым дорогим блокам EN-карты (пары букв; изменённое слово сида + буква).

Задача Andrew от 29.12.2026, 05:45: «дай больше токенов 50–100 тысяч и размышление на максимум». Первая отправка
(parser/l3_brief_en.py, предел 8 000 токенов) дала пустые ответы: весь предел ушёл на размышление.

Чем отличается от l3_brief_en.py (тот файл не меняется):
  • предел ответа вместе с размышлением берётся из задания (max_out, по умолчанию 50 000 токенов);
  • размышление — максимальный уровень, который принимает модель: уровни пробуются по убыванию, отказ API
    «неверный параметр» (HTTP 400) денег не стоит и ведёт к следующему уровню;
  • ответ читается потоком (длинный ответ не обрывается по времени ожидания), расход токенов берётся из потока
    и печатается даже при пустом ответе;
  • при пустом ответе из-за предела повторной попытки НЕТ (повтор стоил бы столько же).

ПЛАТНЫЕ вызовы: по одному на модель. Ничего не меняет и не удаляет, фильтры и сервис не трогает. Ключи поставщиков
берутся из окружения, передаются только в заголовках и на экран не выводятся. В вопросе нет ключей из прогонов.

Запуск:  python -m parser.map_brief_en --brief ops/map_en_brief.json
"""
import os
import sys
import json
import time
import argparse
import importlib.util
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAP_BRIEF_EN_BUILD = "map_brief_en_0.1"
MAX_OUT_DEFAULT = 50000
CONNECT_TIMEOUT, READ_TIMEOUT = 30, 2100         # READ_TIMEOUT — тишина в потоке: пока модель размышляет, поток молчит
TOTAL_LIMIT = 2400                               # общий предел ожидания одной модели, с
LEVELS = {"openai": ["high", "medium"], "gemini": ["high"]}      # по убыванию; 400 «неверный параметр» → следующий
MAX_OUT_FALLBACK = 32000                         # если модель не принимает запрошенный предел (HTTP 400) — этот
QUICK_FAIL_SEC = 30                              # повтор при сбое связи — только если сбой случился быстрее этого (иначе токены уже потрачены)


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class BadParam(Exception):
    """API отказал до генерации (HTTP 400/404/422): денег не стоит, можно пробовать другой уровень."""


def _sse(resp):
    """Строки потока «data: {...}» → разобранные объекты."""
    for raw in resp.iter_lines(decode_unicode=False):
        if not raw:
            continue
        line = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        if not line.startswith("data:"):
            continue
        body = line[5:].strip()
        if not body or body == "[DONE]":
            continue
        try:
            yield json.loads(body)
        except ValueError:
            continue


def _post(url, headers, payload, clean):
    import requests
    r = requests.post(url, headers=headers, json=payload, stream=True, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT))
    if r.status_code in (400, 404, 422):
        try:
            info = clean(json.dumps(r.json(), ensure_ascii=False))
        except Exception:  # noqa: BLE001
            info = "без тела"
        r.close()
        raise BadParam(f"HTTP {r.status_code} {info}")
    if r.status_code != 200:
        try:
            info = clean(r.text[:300])
        except Exception:  # noqa: BLE001
            info = "без тела"
        r.close()
        raise Exception(f"HTTP {r.status_code} {info}")
    return r


def call_openai(url, model_id, key, system, user, level, max_out, clean, tick):
    """Chat Completions потоком. → (текст, расход, причина конца)."""
    payload = {"model": model_id, "stream": True, "stream_options": {"include_usage": True},
               "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}],
               "max_completion_tokens": max_out, "reasoning_effort": level}
    r = _post(url, {"Content-Type": "application/json", "Authorization": f"Bearer {key}"}, payload, clean)
    parts, usage, finish, served, t0 = [], {}, None, None, time.time()
    try:
        for d in _sse(r):
            served = d.get("model") or served
            if isinstance(d.get("usage"), dict):
                usage = d["usage"]
            for ch in d.get("choices") or []:
                piece = (ch.get("delta") or {}).get("content")
                if isinstance(piece, str):
                    parts.append(piece)
                finish = ch.get("finish_reason") or finish
            tick(sum(map(len, parts)))
            if time.time() - t0 > TOTAL_LIMIT:
                finish = finish or "наш предел времени"
                break
    finally:
        r.close()
    think = int((usage.get("completion_tokens_details") or {}).get("reasoning_tokens") or 0)
    return "".join(parts).strip(), {"in": int(usage.get("prompt_tokens") or 0), "out": int(usage.get("completion_tokens") or 0),
                                    "think": think, "served": served}, finish


def call_gemini(url, model_id, key, system, user, level, max_out, clean, tick):
    """generateContent потоком (streamGenerateContent, alt=sse). → (текст, расход, причина конца)."""
    url = url.format(id=model_id).replace(":generateContent", ":streamGenerateContent") + "?alt=sse"
    payload = {"systemInstruction": {"parts": [{"text": system}]},
               "contents": [{"role": "user", "parts": [{"text": user}]}],
               "generationConfig": {"maxOutputTokens": max_out, "thinkingConfig": {"thinkingLevel": level}}}
    r = _post(url, {"Content-Type": "application/json", "x-goog-api-key": key}, payload, clean)
    parts, usage, finish, served, t0 = [], {}, None, None, time.time()
    try:
        for d in _sse(r):
            served = d.get("modelVersion") or served
            if isinstance(d.get("usageMetadata"), dict):
                usage = d["usageMetadata"]
            for c in d.get("candidates") or []:
                for p in ((c.get("content") or {}).get("parts") or []):
                    if isinstance(p, dict) and not p.get("thought") and isinstance(p.get("text"), str):
                        parts.append(p["text"])
                finish = c.get("finishReason") or finish
            tick(sum(map(len, parts)))
            if time.time() - t0 > TOTAL_LIMIT:
                finish = finish or "наш предел времени"
                break
    finally:
        r.close()
    think = int(usage.get("thoughtsTokenCount") or 0)
    return "".join(parts).strip(), {"in": int(usage.get("promptTokenCount") or 0),
                                    "out": int(usage.get("candidatesTokenCount") or 0) + think,
                                    "think": think, "served": served}, finish


CALLERS = {"openai": call_openai, "gemini": call_gemini}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--brief", default="ops/map_en_brief.json")
    ap.add_argument("--only", default="astra,hydro", help="модели через запятую")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args(argv)
    cmp = _load("l3_cmp_en_for_map_brief", os.path.join("parser", "l3_cmp_en.py"))
    brief = json.load(open(a.brief if os.path.isabs(a.brief) else os.path.join(ROOT, a.brief), encoding="utf-8"))
    system, user = brief["system"], "\n".join(brief["user"])
    max_out = int(brief.get("max_out") or MAX_OUT_DEFAULT)
    names = [n for n in a.only.split(",") if n]
    assert all(n in cmp.MODELS and cmp.MODELS[n]["p"] in CALLERS for n in names), names
    worst = sum(max_out * cmp.MODELS[n]["out"] / 1e6 for n in names)
    print(f"бриф {MAP_BRIEF_EN_BUILD}: моделей {len(names)}, вопрос {len(user)} знаков; предел ответа вместе с размышлением {max_out} токенов; "
          f"расход не больше ${worst:.2f} (и вход около ${sum(len(user) / 2 * cmp.MODELS[n]['in'] / 1e6 for n in names):.2f})", flush=True)
    print("ключи поставщиков: " + ", ".join(f"{p} {'есть' if os.environ.get(cmp.KEY_ENV[p], '').strip() else 'нет'}" for p in sorted({cmp.MODELS[n]['p'] for n in names})), flush=True)
    if a.dry:
        print("модели: " + ", ".join(f"{n} ({cmp.MODELS[n]['id']}): уровни {LEVELS[cmp.MODELS[n]['p']]}" for n in names))
        return 0

    def one(name):
        m = cmp.MODELS[name]
        key = os.environ.get(cmp.KEY_ENV[m["p"]], "").strip()
        if not key:
            return name, None, {"err": "нет ключа поставщика"}
        t0, last, notes = time.time(), [0.0], []

        def tick(chars):
            if time.time() - last[0] >= 60:
                last[0] = time.time()
                print(f"… {name}: {time.time() - t0:.0f} с, текста ответа {chars} знаков", flush=True)

        for level in LEVELS[m["p"]]:
            for mo in dict.fromkeys((max_out, min(max_out, MAX_OUT_FALLBACK))):          # сначала запрошенный предел, потом запасной
                refused = False
                for attempt in range(2):                      # вторая попытка — только при быстром сбое связи, не при пустом ответе
                    t1 = time.time()
                    try:
                        text, u, finish = CALLERS[m["p"]](cmp.URLS[m["p"]], m["id"], key, system, user, level, mo, cmp._clean, tick)
                        cost = round((u["in"] * m["in"] + u["out"] * m["out"]) / 1e6, 4)
                        return name, text, {"level": level, "max_out": mo, "sec": round(time.time() - t0, 1), "in": u["in"], "out": u["out"],
                                            "think": u["think"], "cost": cost, "finish": finish, "served": u.get("served"), "notes": notes,
                                            "err": "" if text else f"пустой ответ (finish={finish})"}
                    except BadParam as e:
                        notes.append(f"{level}/{mo}: {e}")
                        refused = True
                        break                                 # отказ до генерации: другой предел или уровень
                    except Exception as e:  # noqa: BLE001
                        notes.append(f"{level}/{mo}, попытка {attempt + 1}: " + cmp._clean(f"{type(e).__name__}: {e}"))
                        if attempt == 0 and time.time() - t1 < QUICK_FAIL_SEC:
                            time.sleep(5)
                            continue
                        return name, None, {"sec": round(time.time() - t0, 1), "err": notes[-1], "notes": notes}
                if not refused:
                    break
        # все отказы были до генерации (денег не стоили): последний запасной путь — обычный вызов без потока, как в l3_brief_en.py
        try:
            cmp.MAX_OUT, cmp.TIMEOUT = min(max_out, MAX_OUT_FALLBACK), 1500
            lvl = [l for l in LEVELS[m["p"]] if l in m["levels"]] or [m["levels"][-1]]
            text, u = cmp.CALLERS[m["p"]](m["p"], m["id"], key, system, user, lvl[0])
            cost = round((u["in"] * m["in"] + u["out"] * m["out"]) / 1e6, 4)
            return name, text, {"level": lvl[0], "max_out": cmp.MAX_OUT, "sec": round(time.time() - t0, 1), "in": u["in"], "out": u["out"],
                                "think": u["think"], "cost": cost, "finish": "без потока", "served": u.get("served"), "notes": notes, "err": ""}
        except Exception as e:  # noqa: BLE001
            notes.append("без потока: " + cmp._clean(f"{type(e).__name__}: {e}"))
        return name, None, {"sec": round(time.time() - t0, 1), "err": "ответа нет", "notes": notes}

    from concurrent.futures import wait
    t_all = time.time()
    with ThreadPoolExecutor(max_workers=max(1, len(names))) as ex:
        futs = [ex.submit(one, n) for n in names]
        pending = set(futs)
        while pending:
            _done, pending = wait(pending, timeout=60)
            if pending:
                print(f"… ждём ответа: {len(pending)} из {len(futs)} моделей ещё думают, прошло {time.time() - t_all:.0f} с", flush=True)
        results = [f.result() for f in futs]
    spent = 0.0
    for name, text, st in results:
        spent += st.get("cost") or 0.0
        print(f"#A {name} " + json.dumps(st, ensure_ascii=False), flush=True)
        for line in (text or "").splitlines():
            print(f"#T {name} | {line}", flush=True)
    print(f"итого: ответили {sum(1 for r in results if r[1])} из {len(results)}, расход ${spent:.4f}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
