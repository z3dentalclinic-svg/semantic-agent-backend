"""
l25_run_en.py — прогон слоя 2.5 английской цепочки (filters/l2_5_filter_en.py, версия 0.2) на сидах целиком.

Берёт принятые ключи сида из результатов цепочки (out/l2-<сид>-mixed/result.jsonl.gz), оценки парсинга —
из файла отпечатков (ops/l25_en_fscores.json: {сид: {отпечаток ключа: оценка}}), сначала запускает справки
сразу на все сиды (как это будет при парсинге), затем раскладывает ключи на три корзины.

ПЛАТНЫЕ вызовы: справка — Gemini (один вызов на сид), судья — OpenAI. Ничего не удаляет и не меняет,
сервис не трогает. На экран — только числа, отпечатки и буквы корзин (V валид, G спорные, T мусор);
ключи не печатаются. Закрытый файл с ключами сохраняется в --save.

Запуск:  python -m parser.l25_run_en --out-base /opt/fgs/prefilter_en/out --scores ops/l25_en_fscores.json
"""

import os
import sys
import gzip
import json
import time
import hashlib
import argparse
import importlib.util

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# L25_RUN_EN_BUILD = "l25_run_en_0.1"
# L25_RUN_EN_BUILD = "l25_run_en_0.2"  # + --fixed-cards: готовые справки со стенда вместо вызова сильной модели (контрольный прогон)
# L25_RUN_EN_BUILD = "l25_run_en_0.3"  # + --card-samples N: по N справок на сид (устойчивость справки); --judge-seeds: судья только на этих сидах

# L25_RUN_EN_BUILD = "l25_run_en_0.4"  # + --card-variant: пробная редакция запроса справки (только для сверки); --only-scored: выборка

# L25_RUN_EN_BUILD = "l25_run_en_0.5"    # печать слов-уточнений сида (#Q) и счётчиков по ним
L25_RUN_EN_BUILD = "l25_run_en_0.6"   # фильтр 0.7: --l2-tag (папка итогов цепочки) и пометки L1.5 «то же условие» из файла итогов

# Пробные редакции запроса справки. ТОЛЬКО ДЛЯ СВЕРКИ: в фильтр текст попадает после утверждения Andrew.
# Ключ — имя; значение — чем заменить строку про уточнение SEED (CARD_QUALIFIER_LINE) в запросе фильтра.
CARD_VARIANTS = {
    "q2": "— Если в SEED есть уточнение (условие, способ, признак), запрос без него — другое. "
          "В строке «Другое» первым пунктом так и напиши: запросы без упоминания этого уточнения.",
}


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def slug_of(seed: str) -> str:
    return ''.join(ch if (ch.isascii() and (ch.islower() or ch.isdigit())) else '-' for ch in seed)[:40]


def fhash(seed: str, key: str) -> str:
    return hashlib.sha256(f"l25f|{seed}|{key}".encode('utf-8')).hexdigest()[:12]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--scores', required=True, help='файл оценок парсинга по отпечаткам ключей')
    ap.add_argument('--save', default=None)
    ap.add_argument('--dry', action='store_true', help='без сети: только состав')
    ap.add_argument('--card-samples', type=int, default=0, help='сколько справок написать на каждый сид (все печатаются); судье идёт первая')
    ap.add_argument('--judge-seeds', default=None, help='короткие имена сидов через «|», на которых запускать судью; пусто — на всех')
    ap.add_argument('--card-variant', default=None, help='пробная редакция запроса справки (CARD_VARIANTS) — только для сверки')
    ap.add_argument('--only-scored', action='store_true', help='брать только ключи, у которых есть оценка парсинга в файле (выборка)')
    ap.add_argument('--l2-tag', default='l2', help='начало имени папки итогов цепочки: l2 (прежние) или l2q (цепочка с L1.5 0.6)')
    ap.add_argument('--fixed-cards', default=None, help='имя набора готовых справок со стенда (parser/l25_cmp_en.py, FIXED_CARDS)')
    a = ap.parse_args(argv)

    l25 = _load('l2_5_filter_en', os.path.join('filters', 'l2_5_filter_en.py'))
    path = a.scores if os.path.isabs(a.scores) else os.path.join(ROOT, a.scores)
    fs = json.load(open(path, encoding='utf-8'))
    seeds = fs['seeds']                                   # {короткое имя: сид}
    print(f"прогон {L25_RUN_EN_BUILD}, фильтр {l25.L25_EN_BUILD}; сидов {len(seeds)}; "
          f"судья {l25.JUDGE_MODEL} ({l25.JUDGE_EFFORT}), потоков {l25.JUDGE_THREADS}; справка {l25.CARD_MODEL}")

    work = {}
    SAME = {}
    for slug, seed in seeds.items():
        assert slug_of(seed) == slug, (slug, seed)
        # p = os.path.join(a.out_base, f"l2-{slug}-mixed", 'result.jsonl.gz')                  (до 0.6)
        p = os.path.join(a.out_base, f"{a.l2_tag}-{slug}-mixed", 'result.jsonl.gz')
        if not os.path.exists(p):
            print(f"#K {slug} нет файла результатов — сид пропущен")
            continue
        valid = set()
        same = set()                                      # фильтр 0.7: ключи с пометкой L1.5 «то же условие»
        with gzip.open(p, 'rt', encoding='utf-8') as f:
            for line in f:
                r = json.loads(line)
                if r.get('label') == 'VALID':
                    valid.add(r['keyword'])
                    if r.get('cond_zone') == 'same':
                        same.add(r['keyword'])
        keys = sorted(valid)
        table = fs['scores'][slug]
        ps = {k: table[fhash(seed, k)] for k in keys if fhash(seed, k) in table}
        if a.only_scored:
            keys = [k for k in keys if k in ps]
        salt = hashlib.sha256("\n".join(keys).encode('utf-8')).hexdigest()[:16]
        # print(f"#K {slug} принятых {len(keys)} | с оценкой парсинга {len(ps)} | {salt}")       (до 0.6)
        # work[seed] = (slug, keys, ps)
        print(f"#K {slug} принятых {len(keys)} | с оценкой парсинга {len(ps)} | с пометкой «то же условие» {len(same)} | {salt}")
        work[seed] = (slug, keys, ps)
        SAME[seed] = same
    if a.dry or not work:
        return 0

    has_o, has_g = bool(os.environ.get('OPENAI_API_KEY', '').strip()), bool(os.environ.get('GEMINI_API_KEY', '').strip())
    print(f"ключ OpenAI: {'есть' if has_o else 'нет'}; ключ Gemini: {'есть' if has_g else 'нет'}")
    if not has_o:
        return 1

    t0 = time.time()
    if a.fixed_cards:                                     # контрольный прогон: те же справки, что были на стенде
        stand = _load('l25_cmp_en_for_run', os.path.join('parser', 'l25_cmp_en.py'))
        fixed = stand.FIXED_CARDS[a.fixed_cards]
        cards = {seed: {'seed': seed, 'ok': True, 'text': fixed[slug], 'model': f'готовая ({a.fixed_cards})', 'sec': 0.0,
                        'cost_usd': 0.0, 'error': ''} for seed, (slug, _k, _p) in work.items()}
    elif a.card_samples > 0 or a.card_variant:            # устойчивость справки: по N штук на сид, все сразу
        from concurrent.futures import ThreadPoolExecutor
        card_sys = None                                   # None — запрос фильтра как есть
        if a.card_variant:
            assert l25.CARD_SYSTEM_RU.count(l25.CARD_QUALIFIER_LINE) == 1
            card_sys = l25.CARD_SYSTEM_RU.replace(l25.CARD_QUALIFIER_LINE, CARD_VARIANTS[a.card_variant])
            print(f"пробная редакция запроса справки: {a.card_variant}")
        jobs = [(seed, i) for seed in work for i in range(max(1, a.card_samples))]
        with ThreadPoolExecutor(max_workers=min(12, len(jobs))) as ex:
            # made = list(ex.map(lambda j: l25.make_seed_card(j[0]), jobs))                      (до 0.4)
            made = list(ex.map(lambda j: l25.make_seed_card(j[0], system_prompt=card_sys), jobs))
        cards = {}
        for (seed, i), c in zip(jobs, made):
            print(f"#C{i} {work[seed][0]} {(c['text'] or '(нет: ' + c['error'] + ')').replace(chr(10), ' ¦ ')}")
            print(f"#Q{i} {work[seed][0]} уточнения: {c.get('qualifiers') or 'нет'} | отброшено: {c.get('qualifiers_dropped') or 'нет'}")
            cards.setdefault(seed, c)                     # судье идёт первая справка сида
        print(f"справок написано {sum(1 for c in made if c['ok'])} из {len(made)}, расход ${sum(c['cost_usd'] for c in made):.4f}, "
              f"время по одной: {sorted(c['sec'] for c in made)} с")
    else:
        cards = l25.make_seed_cards(list(work))           # сразу на все сиды, параллельно
    print(f"справки: {sum(1 for c in cards.values() if c['ok'])} из {len(cards)} за {time.time() - t0:.1f} с "
          f"(по сидам: {[c['sec'] for c in cards.values()]} с), расход ${sum(c['cost_usd'] for c in cards.values()):.4f}")

    saved = {'build': L25_RUN_EN_BUILD, 'filter': l25.L25_EN_BUILD, 'seeds': {}}
    total = {'valid': 0, 'grey': 0, 'trash': 0, 'cost': 0.0, 'sec': 0.0}
    judge_only = set(a.judge_seeds.split('|')) if a.judge_seeds else None
    for seed, (slug, keys, ps) in work.items():
        if judge_only is not None and slug not in judge_only:
            continue
        card = cards[seed]
        print(f"#C {slug} {(card['text'] or '(нет: ' + card['error'] + ')').replace(chr(10), ' ¦ ')}")
        print(f"#Q {slug} уточнения: {card.get('qualifiers') or 'нет'} | отброшено: {card.get('qualifiers_dropped') or 'нет'}")
        # res = l25.apply_l2_5_filter_en({'keywords': list(keys)}, seed, card=card, parse_scores=ps)   (до 0.6)
        res = l25.apply_l2_5_filter_en({'keywords': list(keys)}, seed, card=card, parse_scores=ps, condition_same=SAME.get(seed) or set())
        st = res['l2_5_stats']
        by = {t['keyword']: t for t in res['_l2_5_trace']}
        letters = ''.join({'VALID': 'V', 'GREY': 'G', 'TRASH': 'T'}[by[k]['label']] for k in keys)
        for i in range(0, len(letters), 240):
            print(f"#B {slug} {letters[i:i + 240]}")
        ms = ['e' if by[k]['model_score'] is None else by[k]['model_score'] for k in keys]
        for i in range(0, len(ms), 60):
            print(f"#M {slug} {','.join(str(x) for x in ms[i:i + 60])}")
        short = {k: st.get(k) for k in ('input_valid', 'l2_5_valid', 'l2_5_grey', 'l2_5_trash', 'l2_5_no_score', 'qualifiers', 'l2_5_no_qualifier', 'l2_5_held_by_qualifier', 'l2_5_same_condition', 'batches',
                                        'failed_batches', 'errors', 'wall_time_sec', 'batch_sec_median', 'prompt_tokens',
                                        'output_tokens', 'thinking_tokens', 'cost_usd', 'cost_total_usd', 'threads', 'card')}
        print(f"#S {slug} {json.dumps(short, ensure_ascii=False)}")
        assert len(res['keywords']) == st['l2_5_valid'] and len(res['keywords_grey']) == st['l2_5_grey'] \
            and len(res['anchors']) == st['l2_5_trash']
        total['valid'] += st['l2_5_valid']; total['grey'] += st['l2_5_grey']; total['trash'] += st['l2_5_trash']
        total['cost'] += st['cost_total_usd']; total['sec'] += st['wall_time_sec']
        saved['seeds'][seed] = {'card': card, 'stats': st, 'trace': res['_l2_5_trace']}
    print(f"итого: валид {total['valid']}, спорные {total['grey']}, мусор {total['trash']}; "
          f"судья {total['sec']:.1f} с; расход ${total['cost']:.4f}")
    if a.save:
        os.makedirs(a.save, exist_ok=True)
        fn = os.path.join(a.save, f"l25run-{time.strftime('%Y%m%d-%H%M%S')}.json.gz")
        with gzip.open(fn, 'wt', encoding='utf-8') as f:
            json.dump(saved, f, ensure_ascii=False)
        print(f"закрытый файл с ключами: {fn}")
    return 0


if __name__ == '__main__':
    sys.exit(main())
