"""
l15_probe_en.py — подготовка замера для английского L1.5 (ключи «сид не найден» после L0).

Берёт готовые итоги L0 (result.jsonl.gz, их пишет parser.l0_run_en) и собирает список того, что нужно сравнить
со словами сида: слова ключей «сид не найден» и сами ключи. Сам ничего не считает и ключей не печатает —
на экран идут только числа. Список остаётся в папке итогов на сервере.

Чтобы результат замера можно было читать в открытом журнале, слова и ключи в нём заменяются отпечатками:
sha256 от «соли» и текста. Соль считается из всех ключей прогона, поэтому без файла прогона отпечаток
не восстановить, а у кого прогон есть — тот сопоставит отпечатки со своими ключами.

  python -m parser.l15_probe_en --item "СИД=ПАПКА_ИТОГА_L0" [--item ...] [--want ФАЙЛ] [--all-words N] --out СПИСОК.json

  --want ФАЙЛ      json {слаг сида: {"w": [отпечатки слов], "k": [отпечатки ключей]}} — взять только их
  --all-words N    взять все слова ключей «сид не найден», которые встретились не меньше N раз
"""
import argparse
import collections
import gzip
import hashlib
import json
import os
import re
import sys
from typing import Dict, List

L15_PROBE_EN_BUILD = "l15_probe_en_0.1"

_RX_WORD = re.compile(r"[a-z]+(?:['’\-][a-z]+)*")


def words_of(text: str) -> List[str]:
    """Слова текста: только буквы (с апострофом и дефисом внутри), от двух букв. Числа и модели сюда не входят."""
    return [t for t in _RX_WORD.findall(text.lower()) if len(t) >= 2]


def slug_of(seed: str) -> str:
    return re.sub(r"[^a-z0-9]", "-", seed.lower())[:40]


def salt_of(keys) -> str:
    return hashlib.sha256(("l15|" + "\n".join(sorted(keys))).encode("utf-8")).hexdigest()


def h12(salt: str, text: str) -> str:
    return hashlib.sha256(f"{salt}|{text}".encode("utf-8")).hexdigest()[:12]


def load_result(folder: str) -> List[dict]:
    rows = []
    with gzip.open(os.path.join(folder, "result.jsonl.gz"), "rt", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                rows.append(json.loads(line))
    return rows


def collect(seed: str, rows: List[dict], want: Dict[str, dict], all_words: int) -> dict:
    slug = slug_of(seed)
    salt = salt_of([r["keyword"] for r in rows])
    nf = [r["keyword"] for r in rows if r["label"] == "GREY" and r.get("tail") is None]   # сид не найден
    cnt = collections.Counter(w for k in nf for w in set(words_of(k)))
    w_want = set((want.get(slug) or {}).get("w") or [])
    k_want = set((want.get(slug) or {}).get("k") or [])
    words = set()
    if w_want:                                             # нужные слова ищем во всех ключах прогона
        for r in rows:
            for w in words_of(r["keyword"]):
                if h12(salt, w) in w_want:
                    words.add(w)
    if all_words:
        words |= {w for w, n in cnt.items() if n >= all_words}
    keys = sorted(r["keyword"] for r in rows if h12(salt, r["keyword"]) in k_want) if k_want else []
    return {"slug": slug, "seed": seed, "salt": salt, "seed_words": list(dict.fromkeys(words_of(seed))),
            "words": sorted(words), "keys": keys, "n_keys": len(rows), "n_seed_not_found": len(nf),
            "n_words_seed_not_found": len(cnt), "want_words": len(w_want), "want_keys": len(k_want)}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Список слов и ключей для замера близости (английский L1.5)")
    ap.add_argument("--item", action="append", required=True, metavar="СИД=ПАПКА")
    ap.add_argument("--want", default=None)
    ap.add_argument("--all-words", type=int, default=0)
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    want = json.load(open(a.want, encoding="utf-8")) if a.want else {}
    items = []
    for it in a.item:
        seed, _, folder = it.partition("=")
        if not seed or not folder:
            raise SystemExit(f"--item {it}: нужен вид СИД=ПАПКА")
        x = collect(seed, load_result(folder), want, a.all_words)
        items.append(x)
        print(f"{x['slug']}: ключей {x['n_keys']}, сид не найден {x['n_seed_not_found']}, слов в них "
              f"{x['n_words_seed_not_found']}; к замеру слов {len(x['words'])} (просили {x['want_words']}), "
              f"ключей {len(x['keys'])} (просили {x['want_keys']})")
    with open(a.out, "w", encoding="utf-8") as f:
        json.dump({"build": L15_PROBE_EN_BUILD, "items": items}, f, ensure_ascii=False)
    os.chmod(a.out, 0o640)
    print(f"всего: слов {sum(len(x['words']) for x in items)}, ключей {sum(len(x['keys']) for x in items)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
