"""
build_en_wordnet_index.py — собирает filters/en_wordnet_l15.json.gz для английского L1.5.

Запускается один раз, локально (нужен nltk и его корпус wordnet). На сервере nltk не нужен:
фильтр читает готовый файл. Источник — Princeton WordNet 3.0 (лицензия разрешает распространение,
текст лицензии — filters/en_wordnet_l15.LICENSE.txt).

Что в файле:
  pos   {слово: биты}        1 — существительное, 2 — глагол, 4 — прилагательное,
                             8 — у существительного есть значение «действие» (noun.act)
  exc   {n|v|a: {форма: [леммы]}}   неправильные формы (men → man, got → get)
  subs  {n|v|a: [[окончание, замена], …]}   правила приведения к начальной форме
  comp  {«heat pump»: 0|1}   составные названия из двух слов; 1 — если это разновидность второго слова
                             (running shoe — это shoe; heat pump — не pump)
  syn   {n|v: {слово: [синонимы и однокоренные]}}   по первым трём значениям слова

  python ops/build_en_wordnet_index.py
"""
import gzip
import json
import os

os.environ.setdefault('NLTK_ALLOW_PROXIED_URLOPEN', '1')
from nltk.corpus import wordnet as wn   # noqa: E402

OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'filters', 'en_wordnet_l15.json.gz')
BUILD = 'en_wordnet_l15_0.1'
N_SENSES = 3


def main():
    wn.ensure_loaded()
    pos = {}
    for p, bit in (('n', 1), ('v', 2), ('a', 4)):
        for name in wn.all_lemma_names(pos=p):
            if '_' in name:
                continue
            pos[name] = pos.get(name, 0) | bit
    for s in wn.all_synsets('n'):
        if s.lexname() == 'noun.act':
            for l in s.lemmas():
                n = l.name().lower()
                if '_' not in n and n in pos:
                    pos[n] |= 8
    exc = {p: {k: list(v) for k, v in wn._exception_map[p].items() if '_' not in k} for p in ('n', 'v', 'a')}
    subs = {p: [list(x) for x in wn.MORPHOLOGICAL_SUBSTITUTIONS[p]] for p in ('n', 'v', 'a')}
    comp = {}
    for name in wn.all_lemma_names(pos='n'):
        parts = name.split('_')
        if len(parts) != 2 or not all(x.isalpha() for x in parts):
            continue
        head = set(wn.synsets(parts[1], pos='n'))
        kind = any(head & {x for path in s.hypernym_paths() for x in path} for s in wn.synsets(name, pos='n'))
        comp[name.replace('_', ' ').lower()] = 1 if kind else 0
    syn = {'n': {}, 'v': {}}
    for p in ('n', 'v'):
        for name in wn.all_lemma_names(pos=p):
            if '_' in name:
                continue
            out = set()
            for s in wn.synsets(name, pos=p)[:N_SENSES]:
                for l in s.lemmas():
                    out.add(l.name().lower().replace('_', ' '))
                    for d in l.derivationally_related_forms():
                        out.add(d.name().lower().replace('_', ' '))
            out.discard(name)
            if out:
                syn[p][name] = sorted(out)
    data = {'build': BUILD, 'source': 'Princeton WordNet 3.0', 'pos': pos, 'exc': exc, 'subs': subs, 'comp': comp, 'syn': syn}
    raw = json.dumps(data, ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode('utf-8')
    with open(OUT, 'wb') as f:                              # mtime=0 — файл побайтно одинаков при пересборке
        with gzip.GzipFile(fileobj=f, mode='wb', compresslevel=9, mtime=0) as g:
            g.write(raw)
    print(f"{BUILD}: слов {len(pos)}, составных {len(comp)}, синонимы: сущ. {len(syn['n'])}, гл. {len(syn['v'])}; "
          f"{len(raw) // 1024} КБ → {os.path.getsize(OUT) // 1024} КБ")


if __name__ == '__main__':
    main()
