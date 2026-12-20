"""
Сверка моделей и текстов инструкции для английского L2.5 (filters/l2_5_filter_en.py).

Платные вызовы Gemini. Ничего не удаляет и не меняет: читает готовые результаты цепочки
(out/l2-<сид>-mixed/result.jsonl.gz), берёт из них выборку ПРИНЯТЫХ ключей и отдаёт её модели
в нескольких вариантах. Итог — только на экран и в отдельный закрытый файл; результаты цепочки не трогает.

Что сверяется (один и тот же набор ключей, пачки по 20 в 4 потока, размышление low):
    A   gemini-3.1-flash-lite, русский исходник инструкции
    B   gemini-3.1-flash-lite, английский перевод
    C   gemini-3.5-flash-lite, русский исходник
    D   gemini-3.5-flash-lite, английский перевод
    B2  повтор B   — сколько вердиктов меняется между двумя одинаковыми прогонами
    D2  повтор D
    Bs  B с ответом по схеме
    Ds  D с ответом по схеме
    Cm, Ch  как C, но уровень размышления medium / high (остальные варианты — low)
    Dm, Dh  как D, но уровень размышления medium / high
    E1  как C, но в инструкции новое условие «про другое, чем SEED» (кандидат, не утверждён)
    E2  как E1 плюс строка «Будь очень внимателен, не спеши, у тебя нет права на ошибку.»
    E3  как E2, но пачки по 10 ключей вместо 20
    F1  редакция E2 на gemini-3.1-flash-lite (low)
    F2  редакция E2 на gemini-3.5-flash-lite с уровнем размышления medium

Выборка по каждому сиду: ключи из списка --want (отпечатки размеченных ключей; сами ключи в репозиторий
не кладутся) плюс --per-seed ключей, выбранных по отпечатку (одни и те же при каждом запуске).

На экран — только числа, отпечатки и строки вердиктов (1 / 0 / e — вердикта нет) в порядке ключей по
алфавиту; ключи не печатаются. Ключ Gemini берётся из окружения (GEMINI_API_KEY) и нигде не печатается.

Запуск на сервере: ops/l25_en_cmp.sh. Проверка без сети: --dry (печатает только состав выборки).
"""
import argparse
import gzip
import hashlib
import importlib.util
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# L25_CMP_EN_BUILD = "l25_cmp_en_0.1"   # 8 вариантов, все на уровне размышления low, по очереди
# L25_CMP_EN_BUILD = "l25_cmp_en_0.2"   # + варианты с уровнем размышления medium / high и запуск вариантов одновременно (--parallel)
# L25_CMP_EN_BUILD = "l25_cmp_en_0.3"   # + кандидаты новой редакции инструкции (E1–E3) и пачки по 10 ключей
# L25_CMP_EN_BUILD = "l25_cmp_en_0.4"   # + перемешивание ключей сида перед нарезкой на пачки (G1–G4)
L25_CMP_EN_BUILD = "l25_cmp_en_0.5"     # + редакция после консилиума: «другой объект или другое действие», «каждый запрос отдельно» (H1–H5)

SEEDS = ["rtx 3060 price", "is it worth getting solar panels", "how much does it cost to replace a boiler",
         "can you take ibuprofen", "import car from uk", "what is a heat pump", "epson et 2850 driver download",
         "samsung galaxy s21 screen repair", "car hire no deposit", "best women's running shoes",
         "solicitors london", "mobile tyre fitting near me", "iphone repair"]

M31, M35 = "gemini-3.1-flash-lite", "gemini-3.5-flash-lite"
# RUNS = [  # имя, модель, язык инструкции, ответ по схеме                                   (l25_cmp_en_0.1)
#     ("A", M31, "ru", False), ("B", M31, "en", False), ("C", M35, "ru", False), ("D", M35, "en", False),
#     ("B2", M31, "en", False), ("D2", M35, "en", False), ("Bs", M31, "en", True), ("Ds", M35, "en", True),
# ]
RUNS = [  # имя, модель, язык инструкции, ответ по схеме, уровень размышления
    ("A", M31, "ru", False, "low"), ("B", M31, "en", False, "low"), ("C", M35, "ru", False, "low"), ("D", M35, "en", False, "low"),
    ("B2", M31, "en", False, "low"), ("D2", M35, "en", False, "low"), ("Bs", M31, "en", True, "low"), ("Ds", M35, "en", True, "low"),
    # 0.2 (Andrew 20.12.2026: «на 3.5 поднять уровень мышления до медиум и высокий и оценить результат»)
    ("Cm", M35, "ru", False, "medium"), ("Ch", M35, "ru", False, "high"),
    ("Dm", M35, "en", False, "medium"), ("Dh", M35, "en", False, "high"),
    # 0.3 (Andrew 20.12.2026, 23:09): новое условие без перечня примеров и строка о внимании — его словами
    ("E1", M35, "ru", False, "low"), ("E2", M35, "ru", False, "low"), ("E3", M35, "ru", False, "low"),
    # та же новая редакция (условие + строка о внимании) на более «медленных» настройках: 3.5 на уровне low
    # решает пачками — одну пачку «van for sale» режет целиком, соседнюю целиком оставляет
    ("F1", M31, "ru", False, "low"), ("F2", M35, "ru", False, "medium"),
    # 0.4 (консилиум 20.12.2026: все четыре модели первым пунктом назвали перемешивание): та же редакция, что в E2,
    # но ключи сида перемешаны перед нарезкой на пачки. G1 и G2 — два разных перемешивания (один ключ — разные соседи).
    ("G1", M35, "ru", False, "low"), ("G2", M35, "ru", False, "low"), ("G3", M31, "ru", False, "low"),
    ("G4", M31, "ru", False, "low"),   # 3.1 со вторым перемешиванием: тот же ключ при других соседях
    # 0.5 (Andrew 20.12.2026, 23:40: «да давай посмотрим что получится и добавь один прогон на медиум»):
    # редакция после консилиума, ключи перемешаны; по два перемешивания на модель и один прогон 3.5 на уровне medium
    ("H1", M35, "ru", False, "low"), ("H2", M35, "ru", False, "low"),
    ("H3", M31, "ru", False, "low"), ("H4", M31, "ru", False, "low"),
    ("H5", M35, "ru", False, "medium"),
]
# Что у варианта отличается от обычного: редакция инструкции (см. candidates) и размер пачки.
EXTRA = {
    "E1": {"prompt": "cond"},                       # только новое условие
    "E2": {"prompt": "cond+care"},                  # новое условие и строка о внимании
    "E3": {"prompt": "cond+care", "batch": 10},     # то же, пачки по 10 ключей вместо 20
    "F1": {"prompt": "cond+care"},                  # новая редакция на gemini-3.1-flash-lite (low, temperature 0)
    "F2": {"prompt": "cond+care"},                  # новая редакция на gemini-3.5-flash-lite с уровнем размышления medium
    "G1": {"prompt": "cond+care", "shuffle": 1},    # E2 + перемешивание №1
    "G2": {"prompt": "cond+care", "shuffle": 2},    # E2 + перемешивание №2 (другие соседи у каждого ключа)
    "G3": {"prompt": "cond+care", "shuffle": 1},    # F1 (3.1 low, temperature 0) + перемешивание №1
    "G4": {"prompt": "cond+care", "shuffle": 2},    # F1 + перемешивание №2
    "H1": {"prompt": "obj+sep", "shuffle": 1},      # 3.5 low, редакция после консилиума, перемешивание №1
    "H2": {"prompt": "obj+sep", "shuffle": 2},      # то же, перемешивание №2
    "H3": {"prompt": "obj+sep", "shuffle": 1},      # 3.1 low, редакция после консилиума, перемешивание №1
    "H4": {"prompt": "obj+sep", "shuffle": 2},      # то же, перемешивание №2
    "H5": {"prompt": "obj+sep", "shuffle": 1},      # 3.5 medium, редакция после консилиума, перемешивание №1
}

# Кандидаты новой редакции русской инструкции — НА ПРОВЕРКЕ, в фильтр не внесены (в фильтре только утверждённый текст).
COND_OLD = "— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска."
COND_NEW = ("— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска;\n"
            "— про другое, чем SEED: слова SEED в нём есть, но человек ищет не это.")
CARE_OLD = "Не выдумывай запросу оправданий.\n"
CARE_NEW = "Не выдумывай запросу оправданий.\nБудь очень внимателен, не спеши, у тебя нет права на ошибку.\n"
# Редакция после консилиума (20.12.2026) — НА ПРОВЕРКЕ: условие Andrew с уточнением «другой объект или другое действие»
# и строка «каждый запрос отдельно» вместо строки о внимании (та пачечный эффект не убрала).
COND_OBJ = ("— называет улицу, район или место, про которое ты знаешь, что его нет в городе или стране поиска;\n"
            "— про другой объект или другое действие, чем SEED: слова SEED в нём есть, но человек ищет не это.")
CARE_SEP = "Не выдумывай запросу оправданий.\nКаждый запрос оценивай отдельно: соседние запросы на вердикт не влияют.\n"


def candidates(l25) -> dict:
    base = l25.SYSTEM_PROMPT_RU
    assert base.count(COND_OLD) == 1 and base.count(CARE_OLD) == 1
    cond = base.replace(COND_OLD, COND_NEW)
    # return {"cond": cond, "cond+care": cond.replace(CARE_OLD, CARE_NEW)}                       (до 0.5)
    return {"cond": cond, "cond+care": cond.replace(CARE_OLD, CARE_NEW),
            "obj+sep": base.replace(COND_OLD, COND_OBJ).replace(CARE_OLD, CARE_SEP)}


def _load(name: str, relpath: str):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, relpath))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


def slug_of(seed: str) -> str:
    return ''.join(ch if (ch.isascii() and (ch.islower() or ch.isdigit())) else '-' for ch in seed)[:40]


def h12(kind: str, seed: str, key: str) -> str:
    return hashlib.sha256(f"{kind}|{seed}|{key}".encode('utf-8')).hexdigest()[:12]


def shuffled_order(keys, seed: str, n: int):
    """Порядок ключей сида для отправки: перемешивание по отпечатку (одно и то же при каждом запуске)."""
    return sorted(range(len(keys)), key=lambda i: h12(f'l25shuf{n}', seed, keys[i]))


def select(valid, seed: str, want: set, per_seed: int):
    """Выборка принятых ключей сида: размеченные (по отпечаткам) + per_seed остальных с наименьшим отпечатком."""
    marked = [k for k in valid if h12('l25', seed, k) in want]
    rest = sorted((k for k in valid if h12('l25', seed, k) not in want), key=lambda k: h12('l25s', seed, k))[:per_seed]
    return sorted(set(marked) | set(rest)), len(marked)


def config_for(l25, model: str, lang: str, schema: bool, key: str, thinking: str = "low", name: str = ""):
    pin, pout = l25.PRICES[model]
    extra = EXTRA.get(name, {})
    if extra:
        cfg = config_for(l25, model, lang, schema, key, thinking)
        if "prompt" in extra:
            cfg.system_prompt = candidates(l25)[extra["prompt"]]
        cfg.batch_size = extra.get("batch", cfg.batch_size)
        return cfg
    return l25.L2_5ConfigEN(
        api_key=key, model=model, price_in=pin, price_out=pout, use_schema=schema, prompt_lang=lang, thinking_level=thinking,
        system_prompt=l25.SYSTEM_PROMPT_RU if lang == 'ru' else l25.SYSTEM_PROMPT_EN,
        region=l25.REGION_RU if lang == 'ru' else l25.REGION_EN,
        language=l25.LANGUAGE_RU if lang == 'ru' else l25.LANGUAGE_EN,
        max_retries=2, timeout=90)


def pct(xs, p):
    if not xs:
        return 0.0
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p * (len(xs) - 1))))]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Сверка моделей для английского L2.5')
    ap.add_argument('--out-base', required=True, help='папка с результатами цепочки (в ней l2-<сид>-mixed)')
    ap.add_argument('--want', default=None, help='файл с отпечатками размеченных ключей')
    ap.add_argument('--per-seed', type=int, default=25)
    ap.add_argument('--save', default=None, help='куда сохранить закрытый файл с ключами и вердиктами')
    ap.add_argument('--only', default='', help='имена вариантов через запятую (по умолчанию все)')
    ap.add_argument('--dry', action='store_true', help='без сети: только состав выборки')
    ap.add_argument('--parallel', action='store_true', help='гнать выбранные варианты одновременно (каждый — в свои 4 потока)')
    a = ap.parse_args(argv)

    l25 = _load('l2_5_filter_en', os.path.join('filters', 'l2_5_filter_en.py'))
    want = set(json.load(open(os.path.join(ROOT, a.want) if not os.path.isabs(a.want) else a.want))['hashes']) if a.want else set()
    print(f"сверка {L25_CMP_EN_BUILD}, фильтр {l25.L25_EN_BUILD}; отпечатков размеченных ключей: {len(want)}")

    sample = {}
    for seed in SEEDS:
        slug = slug_of(seed)
        path = os.path.join(a.out_base, f"l2-{slug}-mixed", 'result.jsonl.gz')
        if not os.path.exists(path):
            print(f"#K {slug} нет файла результатов — сид пропущен")
            continue
        valid = []
        with gzip.open(path, 'rt', encoding='utf-8') as f:
            for line in f:
                r = json.loads(line)
                if r.get('label') == 'VALID':
                    valid.append(r['keyword'])
        sel, n_marked = select(valid, seed, want, a.per_seed)
        sample[seed] = sel
        salt = hashlib.sha256("\n".join(sel).encode('utf-8')).hexdigest()[:16]
        print(f"#K {slug} принятых {len(valid)} | в выборке {len(sel)} (размеченных {n_marked}) | {salt}")
    total = sum(len(v) for v in sample.values())
    batches = sum((len(v) + 19) // 20 for v in sample.values())
    print(f"выборка: {total} ключей, {batches} пачек на вариант")
    if a.dry:
        return 0

    key = os.environ.get('GEMINI_API_KEY', '').strip()
    if not key:
        print("ключ Gemini: в окружении нет — останов")
        return 2
    print("ключ Gemini: есть")

    runs = [r for r in RUNS if not a.only or r[0] in a.only.split(',')]
    # проба: по одному короткому запросу на каждый вид запроса — чтобы не тратить весь прогон на отказ
    probe_seed = SEEDS[0]
    probe_keys = sample.get(probe_seed, [])[:3] or ["rtx 3060 price"]
    ok_shapes = {}
    for model, schema, thinking in sorted({(r[1], r[3], r[4]) for r in runs}):
        cfg = config_for(l25, model, 'en', schema, key, thinking)
        cfg.max_retries = 0
        labels, st = l25._run(probe_keys, probe_seed, cfg)
        good = st['failed_batches'] == 0 and all(x is not None for x in labels)
        if not good and schema and getattr(l25, 'SCHEMA_BOUNDS', None):
            l25.SCHEMA_BOUNDS = False                      # схема без границ длины массива
            labels, st = l25._run(probe_keys, probe_seed, cfg)
            good = st['failed_batches'] == 0 and all(x is not None for x in labels)
            print(f"проба {model} схема: повтор без границ длины — {'ок' if good else 'отказ'}")
        ok_shapes[(model, schema, thinking)] = good
        print(f"проба {model}{' схема' if schema else ''} {thinking}: {'ок' if good else 'отказ'} | {st['batch_times']} с | ошибки: {st['errors']}")

    saved = {'build': L25_CMP_EN_BUILD, 'filter': l25.L25_EN_BUILD, 'sample': sample, 'runs': {}}

    def do_run(run):
        """Один вариант на всей выборке. Возвращает (строки для экрана, запись для закрытого файла)."""
        name, model, lang, schema, thinking = run
        lines = []
        if not ok_shapes.get((model, schema, thinking)):
            return [f"#S {name} пропущен: проба не прошла"], None
        tot = {'prompt_tokens': 0, 'output_tokens': 0, 'thinking_tokens': 0, 'cost_usd': 0.0, 'wall_time_sec': 0.0,
               'batches': 0, 'failed_batches': 0}
        times, errors, per_seed = [], set(), {}
        t0 = time.time()
        for seed, keys in sample.items():
            # labels, st = l25._run(keys, seed, config_for(l25, model, lang, schema, key, thinking, name))   (до 0.4)
            shuf = EXTRA.get(name, {}).get("shuffle")
            if shuf:
                order = shuffled_order(keys, seed, shuf)
                got, st = l25._run([keys[i] for i in order], seed, config_for(l25, model, lang, schema, key, thinking, name))
                labels = [None] * len(keys)
                for j, i in enumerate(order):
                    labels[i] = got[j]                       # вердикт возвращается на место ключа в алфавитном порядке
            else:
                labels, st = l25._run(keys, seed, config_for(l25, model, lang, schema, key, thinking, name))
            line = ''.join('e' if x is None else str(x) for x in labels)
            per_seed[seed] = line
            slug = slug_of(seed)
            for i in range(0, len(line), 240):
                lines.append(f"#R {name} {slug} {line[i:i + 240]}")
            for k in tot:
                tot[k] += st[k]
            times += st['batch_times']
            errors |= set(st['errors'])
        n = sum(len(v) for v in per_seed.values())
        zeros = sum(v.count('0') for v in per_seed.values())
        none = sum(v.count('e') for v in per_seed.values())
        out = {'model': model, 'text': lang, 'schema': schema, 'thinking': thinking, 'extra': EXTRA.get(name, {}),
               'keys': n, 'cut': zeros, 'no_verdict': none,
               'prompt_tokens': tot['prompt_tokens'], 'output_tokens': tot['output_tokens'],
               'thinking_tokens': tot['thinking_tokens'], 'cost_usd': round(tot['cost_usd'], 5),
               'cost_per_1000_keys_usd': round(tot['cost_usd'] / n * 1000, 5) if n else 0,
               'wall_sec': round(tot['wall_time_sec'], 1), 'keys_per_sec': round(n / tot['wall_time_sec'], 1) if tot['wall_time_sec'] else 0,
               'batch_sec_median': round(pct(times, 0.5), 2), 'batch_sec_p90': round(pct(times, 0.9), 2),
               'batches': tot['batches'], 'failed_batches': tot['failed_batches'], 'errors': sorted(errors)[:3],
               'elapsed_sec': round(time.time() - t0, 1)}
        lines.append(f"#S {name} {json.dumps(out, ensure_ascii=False)}")
        return lines, {'stats': out, 'labels': per_seed}

    if a.parallel and len(runs) > 1:
        from concurrent.futures import ThreadPoolExecutor
        print(f"варианты идут одновременно: {', '.join(r[0] for r in runs)}")
        with ThreadPoolExecutor(max_workers=len(runs)) as ex:
            done = list(ex.map(do_run, runs))
    else:
        done = [do_run(r) for r in runs]
    for run, (lines, entry) in zip(runs, done):
        print("\n".join(lines))
        if entry:
            saved['runs'][run[0]] = entry

    if a.save:
        os.makedirs(a.save, exist_ok=True)
        p = os.path.join(a.save, time.strftime('l25cmp-%Y%m%d-%H%M%S.json.gz'))
        with gzip.open(p, 'wt', encoding='utf-8') as f:
            json.dump(saved, f, ensure_ascii=False)
        print(f"закрытый файл с ключами и вердиктами: {p}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
