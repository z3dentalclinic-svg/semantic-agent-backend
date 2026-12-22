"""
l25_cards_probe_en.py — проба запроса справки о сиде: что пишет автор справки по пробной редакции запроса.

Сейчас проверяется пробная пятая строка «Равнозначные: …» (filters/l2_5_filter_en.CARD_SYSTEM_RU_EQUIV_TEST):
какие равнозначные условия автор называет к уточнениям сида и одинаковы ли они от справки к справке.
ПЛАТНЫЕ вызовы автора справки (около 1 цента за справку). Судья не вызывается, ключи парсинга не читаются.
На экран — тексты справок (их пишет модель; ключей парсинга в них нет).

  python -m parser.l25_cards_probe_en --seeds "car hire no deposit=3|iphone repair=1" [--variant equiv|current]
"""
import argparse
import importlib.util
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
L25_CARDS_PROBE_EN_BUILD = "l25_cards_probe_en_0.1"


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, rel))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--seeds', required=True, help='сиды через «|», после «=» — сколько справок написать')
    ap.add_argument('--variant', default='equiv', help='equiv — пробный запрос с пятой строкой; current — запрос фильтра как есть')
    ap.add_argument('--budget', type=float, default=0.30, help='потолок расхода, $')
    a = ap.parse_args(argv)
    l25 = _load('l2_5_filter_en', os.path.join('filters', 'l2_5_filter_en.py'))
    # system = l25.CARD_SYSTEM_RU_EQUIV_TEST if a.variant == 'equiv' else None                 (до второй пробной редакции)
    # system = {'equiv': l25.CARD_SYSTEM_RU_EQUIV_TEST, 'equiv2': l25.CARD_SYSTEM_RU_EQUIV2_TEST}.get(a.variant)   (до 22.12.2026, вечер)
    # 22.12.2026: пробные строки «Равнозначные» и «Близкие» из фильтра убраны (решение Andrew); код с ними — коммит 22bd4e7
    if a.variant in ('equiv', 'equiv2') and not hasattr(l25, 'CARD_SYSTEM_RU_EQUIV_TEST'):
        print("пробные строки справки убраны из фильтра 22.12.2026 — проба не запускается (код с ними: коммит 22bd4e7)")
        return 1
    system = {'equiv': getattr(l25, 'CARD_SYSTEM_RU_EQUIV_TEST', None), 'equiv2': getattr(l25, 'CARD_SYSTEM_RU_EQUIV2_TEST', None)}.get(a.variant)
    jobs = []
    for part in a.seeds.split('|'):
        seed, _, n = part.partition('=')
        jobs += [(seed.strip(), i) for i in range(int(n or 1))]
    est = len(jobs) * 0.012
    print(f"проба справок {L25_CARDS_PROBE_EN_BUILD}, фильтр {l25.L25_EN_BUILD}; автор {l25.CARD_MODEL} ({l25.CARD_THINKING}); "
          f"запрос: {a.variant}; справок {len(jobs)}; ключ OpenAI: {'есть' if os.environ.get('OPENAI_API_KEY', '').strip() else 'нет'}")
    if est > a.budget:
        print(f"оценка расхода ${est:.2f} выше потолка ${a.budget:.2f} — останов")
        return 1
    with ThreadPoolExecutor(max_workers=min(12, len(jobs))) as ex:
        cards = list(ex.map(lambda j: l25.make_seed_card(j[0], system_prompt=system), jobs))
    for (seed, i), c in zip(jobs, cards):
        print(f"#C {seed} | s{i} | " + json.dumps({
            'ok': c['ok'], 'lines': (c['text'].split('\n')[1:] if c['text'] else []), 'qualifiers': c.get('qualifiers'),
            'equivalents': c.get('equivalents'), 'near': c.get('near_conditions'), 'dropped': (c.get('qualifiers_dropped') or []) + (c.get('equivalents_dropped') or []),
            'sec': c['sec'], 'cost': c['cost_usd'], 'out': c['output_tokens'], 'think': c['thinking_tokens'], 'error': c['error']},
            ensure_ascii=False))
    print(f"итого: справок {sum(1 for c in cards if c['ok'])} из {len(cards)}, расход ${sum(c['cost_usd'] for c in cards):.4f}, "
          f"время по одной: {sorted(c['sec'] for c in cards)} с")
    return 0


if __name__ == '__main__':
    sys.exit(main())
