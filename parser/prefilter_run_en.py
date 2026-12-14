"""
prefilter_run_en.py — запуск английского пре-фильтра на готовых прогонах парсеров (командная строка).

Ничего не парсит и не трогает работающий сервис: читает файлы ключей прогонов (keywords.jsonl.gz), считает
правила R1–R13 и оценку f (filters/pre_filter_en.py) и пишет итог в свою папку.

Запуск (из корня проекта):
  python -m parser.prefilter_run_en --seed "iphone repair" \\
      --run suffix=20261206-002709 --run prefix=20261206-223405 \\
      --run infix=20261208-220403 --run missed=20261209-073307 --out /папка/итога

  --run ПАРСЕР=ПРОГОН   прогон: id (ищется в папке прогонов этого парсера) или путь к keywords.jsonl.gz;
                        порядок --run = порядок источников ключа (как в сводке ключей);
  --mode v1|baseline    v1 — с правками 13–14.12 (по умолчанию), baseline — как в исследовании 13.12;
  --out ПАПКА           куда писать result.jsonl.gz (по строке на ключ) и summary.json (только числа);
  --count-runs          число парсеров = число прогонов (так считалось в исследовании 13.12 на iphone repair).

На экран выводятся только числа (ключи не печатаются).
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import resource
import sys
import time

import importlib.util

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def _load(name: str, relpath: str):
    """Модуль по пути к файлу. Пре-фильтр берётся так, а не через пакет filters: пакет при импорте тянет русские
    фильтры и их библиотеки, а английскому пре-фильтру они не нужны."""
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, relpath))
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


_pf = _load('pre_filter_en', os.path.join('filters', 'pre_filter_en.py'))
PreFilterEN, PREFILTER_EN_BUILD = _pf.PreFilterEN, _pf.PREFILTER_EN_BUILD

from parser.prefilter_input_en import breakage_info, load_records, INPUT_EN_BUILD   # noqa: E402

RUNS_ENV = {'suffix': ('SUFFIX_EN_RUNS_DIR', 'suffix_en_runs'), 'prefix': ('PREFIX_EN_RUNS_DIR', 'prefix_en_runs'),
            'infix': ('INFIX_EN_RUNS_DIR', 'infix_en_runs'), 'missed': ('MISSED_EN_RUNS_DIR', 'missed_en_runs')}


def run_file(parser: str, value: str) -> str:
    """Путь к файлу ключей прогона: сам путь либо id прогона в папке прогонов парсера (как в *_endpoint_en)."""
    if os.path.isfile(value):
        return value
    env, name = RUNS_ENV[parser]
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for d in (os.getenv(env), os.path.join('/var/data', name), os.path.join(root, name)):
        if d:
            p = os.path.join(d, value, 'keywords.jsonl.gz')
            if os.path.isfile(p):
                return p
    raise SystemExit(f'не найден файл ключей прогона: {parser}={value}')


def digest(R: dict) -> str:
    """Отпечаток итога (для сверки двух запусков на одних данных): ключ, вердикт, правило, двойник, класс, f, полоса, пометка."""
    h = hashlib.sha256()
    for k in sorted(R):
        x = R[k]
        # h.update(f"{k}\t{x['action']}\t{x['rule']}\t{x['twin']}\t{x.get('mech')}\t{x.get('f')}\t{x.get('band')}\n".encode('utf-8'))   # до pre_en_0.2 (без пометки)
        h.update(f"{k}\t{x['action']}\t{x['rule']}\t{x['twin']}\t{x.get('mech')}\t{x.get('f')}\t{x.get('band')}\t{x.get('note') or ''}\n".encode('utf-8'))
    return h.hexdigest()


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Английский пре-фильтр на готовых прогонах парсеров')
    ap.add_argument('--seed', required=True)
    ap.add_argument('--run', action='append', required=True, metavar='ПАРСЕР=ПРОГОН')
    ap.add_argument('--mode', default='v1', choices=('v1', 'baseline'))
    ap.add_argument('--out', default=None)
    ap.add_argument('--count-runs', action='store_true', help='число парсеров = число прогонов (так считалось в исследовании 13.12)')
    a = ap.parse_args(argv)

    t0 = time.time()
    runs = []
    for r in a.run:
        parser, _, value = r.partition('=')
        if parser not in RUNS_ENV or not value:
            raise SystemExit(f'--run {r}: нужен вид ПАРСЕР=ПРОГОН, парсер — suffix / prefix / infix / missed')
        path = run_file(parser, value)
        name = value if not os.path.isfile(value) else os.path.basename(value).replace('.keywords.jsonl.gz', '')
        runs.append((f'{parser}:{name}', parser, path))

    records, info = load_records(a.seed, runs)
    toks, bmap = breakage_info(a.seed)
    F = PreFilterEN(a.seed, toks, mode=a.mode, breakage_map=bmap, count_runs_as_parsers=a.count_runs)
    R = F.run(records)

    act = collections.Counter((x['action'] or 'в работе') for x in R.values())
    summary = {
        'build': PREFILTER_EN_BUILD, 'input_build': INPUT_EN_BUILD, 'mode': a.mode, 'seed': a.seed,
        'runs': [r[0] for r in runs], 'python': sys.version.split()[0],
        'keys': len(R), 'sources': info['sources'], 'sources_without_query': info['sources_without_query'],
        'lost_by_type': info['lost_by_type'],
        'verdicts': dict(act), 'rules': F.stats.get('rules'), 'bands': F.stats.get('bands'),
        'mech_in_work': F.stats.get('mech_in_work'), 'p0': F.stats.get('p0'), 'f': F.stats.get('f'),
        'collocations': F.stats.get('collocations'),
        'digest': digest(R),
        'seconds': round(time.time() - t0, 1),
        'peak_memory_mb': round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024),
    }
    if a.out:
        os.makedirs(a.out, exist_ok=True)
        with gzip.open(os.path.join(a.out, 'result.jsonl.gz'), 'wt', encoding='utf-8', compresslevel=6) as f:
            for k in sorted(R):
                x = R[k]
                f.write(json.dumps({'keyword': k, 'original': x.get('original'), 'action': x['action'], 'rule': x['rule'],
                                    'twin': x['twin'], 'mech': x.get('mech'), 'f': x.get('f'), 'band': x.get('band'), 'note': x.get('note') or '',
                                    'head': x.get('head'), 'parsers': sorted(x['parsers']), 'n_sources': len(x['queries'])},
                                   ensure_ascii=False) + '\n')
        with open(os.path.join(a.out, 'summary.json'), 'w', encoding='utf-8') as f:
            json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
