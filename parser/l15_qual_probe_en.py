"""
l15_qual_probe_en.py — замер: видит ли модель векторов L1.5, что условие в ключе близко к уточнению сида.

Вопрос (Andrew, 22.12.2026): ключ «car hire no credit card» при сиде «car hire no deposit» — тот же интент, это валид;
а «7 seater car hire kildare» — без уточнения, это мусор. Может ли их различить модель векторов, которая уже стоит
в сервисе (MiniLM, filters/shared_model.py), без платных моделей?

БЕСПЛАТНО: платные модели не вызываются. Ничего не меняет: файлы модели только читает, сервис не трогает.
Считает два набора:
  1) фразы, написанные вручную (в файле списка, раздел phrases) — печатаются целиком, это не данные парсинга;
  2) ключи из готовых результатов цепочки (по отпечаткам из раздела seeds) — на экран только отпечаток и числа.

Для каждого ключа берётся остаток — слова ключа без слов сида, не входящих в уточнение (car, hire). Считается:
  whole — близость всего ключа ко всему сиду;
  rem   — близость остатка к уточнению («no credit card dublin airport» ↔ «no deposit»);
  ng    — лучшая близость куска остатка в 1–3 слова к уточнению («no credit card» ↔ «no deposit»), с его местом и длиной;
  word  — лучшая близость одного слова остатка к знаменательному слову уточнения («credit» ↔ «deposit») —
          так близость слов считает нынешний L1.5.

  <python сервиса> parser/l15_qual_probe_en.py СПИСОК.json ПАПКА_РЕЗУЛЬТАТОВ ПАПКА_КЕША [ПОТОКОВ]
"""
import gzip
import hashlib
import json
import os
import re
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import l15_embed_en as E   # noqa: E402  (загрузка модели сервиса)

# L15_QUAL_PROBE_EN_BUILD = "l15_qual_probe_en_0.1"
L15_QUAL_PROBE_EN_BUILD = "l15_qual_probe_en_0.2"   # 0.2: несколько уточнений у одного сида (раздел seeds — список)
TOKEN = re.compile(r"[a-z0-9]+(?:'[a-z]+)?")


def slug_of(seed: str) -> str:
    return re.sub(r"[^a-z0-9]", "-", seed.lower())[:40]


def qhash(seed: str, key: str) -> str:
    return hashlib.sha256(f"l15q|{seed}|{key}".encode("utf-8")).hexdigest()[:12]


def toks(text: str):
    return TOKEN.findall(text.lower())


def stem(w: str) -> str:
    for suf in ("ing", "es", "s"):
        if len(w) > len(suf) + 2 and w.endswith(suf):
            return w[:-len(suf)]
    return w


def remainder(seed: str, qualifier: str, key: str):
    """Слова ключа без слов сида, не входящих в уточнение (порядок сохраняется)."""
    q = {stem(t) for t in toks(qualifier)}
    drop = {stem(t) for t in toks(seed)} - q
    return [t for t in toks(key) if stem(t) not in drop]


def ngrams(words, nmax=3):
    out = []
    for n in range(1, nmax + 1):
        for i in range(0, len(words) - n + 1):
            out.append((i, n, " ".join(words[i:i + n])))
    return out


def main(argv) -> int:
    want = json.load(open(argv[1], encoding="utf-8"))
    out_base, folder = argv[2], argv[3]
    threads = int(argv[4]) if len(argv) > 4 else 1
    t0 = time.time()
    texts = {}                                              # текст → None (потом вектор)
    jobs = []                                               # (сид, уточнение, отпечаток, ключ, остаток)
    # for slug, s in want.get("seeds", {}).items():                                      (до 0.2: словарь «сид → одно уточнение»)
    seeds = want.get("seeds", [])
    if isinstance(seeds, dict):
        seeds = list(seeds.values())
    for s in seeds:
        seed, qual, need = s["seed"], s["qualifier"], set(s["hashes"])
        slug = slug_of(seed)
        p = os.path.join(out_base, f"l2-{slug}-mixed", "result.jsonl.gz")
        found = 0
        with gzip.open(p, "rt", encoding="utf-8") as f:
            for line in f:
                k = json.loads(line)["keyword"]
                h = qhash(seed, k)
                if h in need:
                    need.discard(h)
                    found += 1
                    rem = remainder(seed, qual, k)
                    jobs.append((slug + "|" + qual.replace(" ", "_"), seed, qual, h, k, rem))
                    for t in [seed, qual, k, " ".join(rem)] + [g for _, _, g in ngrams(rem)] + [w for w in toks(qual) if len(w) >= 4]:
                        if t:
                            texts[t] = None
        print(f"#S {slug} уточнение «{qual}»: ключей найдено {found} из {len(s['hashes'])}")
    for p in want.get("phrases", []):
        seed, qual = p["seed"], p["qualifier"]
        for c in p["cands"]:
            ctx = re.sub(r"\s+", " ", seed.replace(qual, c)).strip()
            for t in (seed, qual, c, ctx):
                texts[t] = None
    print(f"{L15_QUAL_PROBE_EN_BUILD}: текстов {len(texts)}, ключей {len(jobs)}")

    model = E.load_minilm(threads, folder)
    todo = list(texts)
    for i in range(0, len(todo), 64):
        part = todo[i:i + 64]
        for t, v in zip(part, model.embed(part)):
            v = np.asarray(v, dtype=np.float32)
            n = float(np.linalg.norm(v))
            texts[t] = v / n if n > 0 else v
    print(f"векторы посчитаны за {time.time() - t0:.1f} с")

    def sim(a, b):
        return float(texts[a] @ texts[b]) if (a in texts and b in texts and texts[a] is not None and texts[b] is not None) else -1.0

    for p in want.get("phrases", []):
        seed, qual = p["seed"], p["qualifier"]
        for c in p["cands"]:
            ctx = re.sub(r"\s+", " ", seed.replace(qual, c)).strip()
            print(f"#P {seed} | {qual} | {c} | {sim(qual, c):.3f} | {sim(seed, ctx):.3f}")
    for slug, seed, qual, h, k, rem in jobs:
        r = " ".join(rem)
        best = (-1.0, 0, 0)
        for i, n, g in ngrams(rem):
            s = sim(qual, g)
            if s > best[0]:
                best = (s, i, n)
        qw = [w for w in toks(qual) if len(w) >= 4] or toks(qual)
        wmax = max([sim(a, b) for a in qw for b in rem if len(b) >= 3] or [-1.0])
        print(f"#K {slug} {h} whole={sim(seed, k):.3f} rem={(sim(qual, r) if r else -1.0):.3f} ng={best[0]:.3f}@{best[1]}+{best[2]} word={wmax:.3f} n={len(rem)}")
    print(f"готово за {time.time() - t0:.1f} с")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
