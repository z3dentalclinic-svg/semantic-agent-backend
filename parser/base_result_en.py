"""
Base Result EN v0.2 — годные ключи одного сида прямо из итога цепочки (Andrew 28.12.2026, 19:16: «дай файл can you take ibuprofen, где только
годные ключи, которые прошли все фильтры»). Берёт последний прогон цепочки по сиду (w9, если есть, иначе w8), строки с меткой VALID.
Только читает итог цепочки. Ничего не пишет и не меняет. Платных запросов нет. На экран — числа; ключи — зашифрованной выгрузкой.
"""
import argparse
import collections
import gzip
import json
import os

from parser.planner_deep_en import export                                                 # выгрузка ключом опытов
from parser.raw_count_en import slug_of

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KEEP = ('keyword', 'label', 'code', 'l25_score', 'l3', 'reason', 'double', 'band', 'f', 'mech', 'parsers', 'sources', 'note', 'l0', 'l15', 'l2', 'layer', 'by')


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'base_result_en_job.json'), encoding='utf-8'))
    for seed in job['seeds']:
        tag = next((t for t in ('w9', 'w8') if os.path.isfile(os.path.join(a.out_base, f"{t}-{slug_of(seed)}", 'result.jsonl.gz'))), None)
        d = os.path.join(a.out_base, f"{tag}-{slug_of(seed)}")
        rows, n, fields, codes = [], collections.Counter(), collections.Counter(), collections.Counter()
        with gzip.open(os.path.join(d, 'result.jsonl.gz'), 'rt', encoding='utf-8') as g:
            for line in g:
                o = json.loads(line)
                n[o.get('label')] += 1
                fields.update(o.keys())
                if o.get('label') == 'VALID':
                    codes[str(o.get('code'))[:12]] += 1
                    if not job.get('only_l3') or o.get('l3') is not None or str(o.get('code')) not in ('V', 'U'):   # 0.2: только ключи, которые решал L3
                        rows.append({k: o[k] for k in KEEP if k in o})
        meta = {}
        try:
            meta = json.load(open(os.path.join(d, 'meta.json'), encoding='utf-8'))
        except Exception:                                     # noqa: BLE001
            pass
        print(f"== {slug_of(seed)}: прогон {tag}; метки {dict(n)}; поля строки {sorted(fields)}; коды годных {dict(codes.most_common(12))}", flush=True)
        print(f"   meta: {json.dumps({k: v for k, v in meta.items() if isinstance(v, (int, float, str, bool)) and len(str(v)) < 60}, ensure_ascii=False)[:700]}", flush=True)
        export('base-result-' + slug_of(seed), {'seed': seed, 'tag': tag, 'labels': dict(n), 'rows': rows})
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
