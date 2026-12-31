"""
Bigram Check EN v0.1 — проверка правки suffix_parser_en 0.13: пары букв после сида идут через chrome, порог 10
(Andrew 31.12.2026, 05:09 и 05:18: «да»).
ОТДЕЛЬНЫЙ запуск: суффиксный EN-парсер в сокращённом составе (базовая карта и блок «эксперимент»; без поломок, триггеров,
блоков «человеческая сессия» и «мобильный», без доп. агентов). Результат прогона никуда не сохраняется, сервис не трогается.
Платных запросов нет (только подсказки Google).
На каждом сиде задания проверяется по трассе прогона:
  1) все пары X_BG ушли через chrome, курсор в конце строки, этап chrome_bigrams; этапа firefox_bigrams с запросами нет;
  2) пары ушли ровно по тем буквам, где "seed x" (курсор в конце либо без курсора) вернул у chrome не меньше
     BIGRAM_CHROME_MIN подсказок; если chrome букву не отправлял — у firefox;
  3) число пар = 26 × число таких букв, и столько же заявлено в health.bigram.
На экран — только числа.
"""
import argparse
import asyncio
import collections
import json
import os
import time

from parser.deep_prefix_en import ROOT, busy
from parser.live_brief_en import ABC, country_of
from parser.raw_count_en import RUNS_ENV, run_dirs, slug_of

BIGRAM_CHECK_EN_BUILD = 'bigram_check_en_0.1'


def expected(trace, seed_lower, thr):
    """Трасса → (буквы, по которым должны уйти пары; ответы chrome; ответы firefox)."""
    cnt = {'chrome': {}, 'firefox': {}}
    types = {'chrome': ('E', 'E_simple_chr'), 'firefox': ('E', 'E_simple')}
    for t in trace:
        ag = str(t.get('agent') or '')
        if ag not in cnt or t.get('suffix_type') not in types[ag] or t.get('status') not in ('ok', 'empty'):
            continue
        q = str(t.get('query_sent') or '')
        if t.get('cp_override') not in (None, -1, len(q)):
            continue
        k = q.lower()
        cnt[ag][k] = max(cnt[ag].get(k, 0), int(t.get('results_count') or 0))
    exp = []
    for c in ABC:
        k = f'{seed_lower} {c}'
        if k in cnt['chrome']:
            if cnt['chrome'][k] >= thr:
                exp.append(c)
        elif cnt['firefox'].get(k, 0) >= thr:
            exp.append(c)
    chr_n = {c: cnt['chrome'].get(f'{seed_lower} {c}') for c in ABC}
    ff_n = {c: cnt['firefox'].get(f'{seed_lower} {c}') for c in ABC}
    return exp, chr_n, ff_n


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True)
    ap.parse_args(argv)
    ld = lambda nm: json.load(open(os.path.join(ROOT, 'ops', nm), encoding='utf-8'))
    table, job, t0 = ld('chain_en_seeds.json')['seeds'], ld('bigram_check_en_job.json'), time.time()
    if busy():
        print('идёт прогон EN-парсеров — останов'); return 1
    from parser.missed_endpoint_en import _proven_tempo
    from parser.suffix_parser_en import BIGRAM_AGENT, BIGRAM_CHROME_MIN, PARSER_BUILD, SuffixParserEN
    tempo = _proven_tempo()
    dirs = {p: run_dirs(p) for p in RUNS_ENV}
    print(f"{BIGRAM_CHECK_EN_BUILD}; парсер {PARSER_BUILD}; агент пар {BIGRAM_AGENT}; порог {BIGRAM_CHROME_MIN}; сидов {len(job['seeds'])}", flush=True)
    parser, bad = SuffixParserEN(lang='en'), 0
    for seed in job['seeds']:
        country, language, city = country_of(seed, table, dirs)
        pr = asyncio.run(parser.parse(seed, country=country, language=language, city=city, include_triggers=False, include_morph=False,
                                      include_human=False, include_mobile=False, include_extra_agents=False, **tempo))
        tr = pr.trace
        seq = (pr.health or {}).get('sequential') or {}
        info = (pr.health or {}).get('bigram') or {}
        stages = {s.get('stage'): s for s in (seq.get('stages') or [])}
        exp, chr_n, ff_n = expected(tr, seed.lower(), BIGRAM_CHROME_MIN)
        bg = [t for t in tr if t.get('suffix_type') == 'X_BG']
        ag = collections.Counter(str(t.get('agent')) for t in bg)
        cpt = collections.Counter(str(t.get('cp_tag')) for t in bg)
        stt = collections.Counter(str(t.get('status')) for t in bg)
        letters = sorted({str(t.get('suffix_val'))[:1] for t in bg})
        cp_ok = sum(1 for t in bg if t.get('cp_override') == len(str(t.get('query_sent') or '')))
        with_res = sum(1 for t in bg if int(t.get('results_count') or 0) > 0)
        sug = sum(int(t.get('results_count') or 0) for t in bg)
        keys = {str(x).lower() for t in bg for x in (t.get('results') or [])}
        print(f"== {slug_of(seed)} (страна {country}): запросов в трассе {len(tr)}; остановка {seq.get('aborted')}; {time.time() - t0:.0f} с", flush=True)
        print(f"   буква у chrome: отправлено {sum(v is not None for v in chr_n.values())} из 26, с ответом ≥{BIGRAM_CHROME_MIN}: {sum((v or 0) >= BIGRAM_CHROME_MIN for v in chr_n.values())}, "
              f"с 15: {sum((v or 0) >= 15 for v in chr_n.values())}; у firefox: отправлено {sum(v is not None for v in ff_n.values())}, с 10: {sum((v or 0) >= 10 for v in ff_n.values())}", flush=True)
        print(f"   health.bigram: агент {info.get('agent')}, порог {info.get('limit')}, букв {len(info.get('full_letters') or [])}, по ответу firefox {len(info.get('by_firefox') or [])}, запросов {info.get('requests')}", flush=True)
        print(f"   пары в трассе: {len(bg)}; агенты {dict(ag)}; курсор {dict(cpt)}; статусы {dict(stt)}; с подсказками {with_res}; подсказок {sug}; разных {len(keys)}", flush=True)
        for nm in ('chrome_bigrams', 'firefox_bigrams'):
            s = stages.get(nm)
            print(f"   этап {nm}: " + (f"запросов {s.get('requests')}, адресов {s.get('ips')}, статусы {s.get('statuses')}, секунд {s.get('seconds')}" if s else 'не запускался'), flush=True)
        checks = [('все пары через chrome', set(ag) <= {'chrome'} and len(bg) > 0),
                  ('курсор в конце строки у всех пар', cp_ok == len(bg) and set(cpt) <= {'end'}),
                  ('буквы пар = буквы с ответом не меньше порога', letters == sorted(exp)),
                  ('число пар = 26 × букв', len(bg) == 26 * len(exp)),
                  ('health.bigram совпадает с трассой', info.get('requests') == len(bg) and sorted(info.get('full_letters') or []) == sorted(exp) and info.get('agent') == 'chrome'),
                  ('этап chrome_bigrams есть, firefox_bigrams нет', 'chrome_bigrams' in stages and 'firefox_bigrams' not in stages)]
        for nm, ok in checks:
            bad += not ok
            print(f"   {'ДА ' if ok else 'НЕТ'} — {nm}", flush=True)
        if seq.get('aborted'):
            print('   прогон остановлен парсером по сбоям — остальные сиды не шлются', flush=True)
            break
    print(f"ИТОГ: {'все проверки пройдены' if not bad else f'не пройдено проверок: {bad}'}; {time.time() - t0:.0f} с", flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
