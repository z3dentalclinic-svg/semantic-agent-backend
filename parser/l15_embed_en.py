"""
l15_embed_en.py — замер близости для английского L1.5 той же моделью векторов, что стоит в сервисе (русский L1.5).

Запускается интерпретатором сервиса (в нём есть fastembed), но ничего у сервиса не меняет: файлы модели только
читает (без обращения к сети), свои векторы складывает в свою папку, постоянный кеш векторов сервиса не трогает.
Вектор считается так же, как в filters/e5_model.py: приставка «query: », по одному тексту за раз, нормировка.

На экран — только отпечатки (см. parser/l15_probe_en.py) и числа: близость ×1000.
  W слаг отпечаток_слова   c1 … cN cP     — к каждому слову сида по порядку и к сиду целиком
  K слаг отпечаток_ключа   c1 … cN cP     — то же для ключа целиком
  B слаг отпечаток_пары    c1 … cN cP     — то же для пары соседних слов
Цели (c1 … cN) перечислены в строке #S: слова сида, затем пары его соседних слов.

  <python сервиса> parser/l15_embed_en.py СПИСОК.json ПАПКА_КЕША [потоков] [e5|minilm|e5full]

e5full — полная (не квантованная) multilingual-e5-large, backend e5_large в filters/e5_model.py; строки Wf / Bf / Kf.

Вторая модель (minilm) — та, что сервис использует в L2 (filters/shared_model.py). Если её файлов на диске не видно,
она скачивается в свою папку ПАПКА_КЕША/models (не в папки сервиса).
"""
import json
import os
import sys
import time

import numpy as np

L15_EMBED_EN_BUILD = "l15_embed_en_0.4"
MODEL = "morgendigital/multilingual-e5-large-quantized"    # как backend e5_large_q в filters/e5_model.py
MODEL_FILE = "onnx/model_quantized.onnx"
DIM = 1024
PREFIX = "query: "
MODEL_DIR = os.environ.get("L15_MODEL_DIR", "/var/data/models")
PHASE = "start"                                            # для сообщения об ошибке: где остановились


def h12(salt: str, text: str) -> str:
    import hashlib
    return hashlib.sha256(f"{salt}|{text}".encode("utf-8")).hexdigest()[:12]


MINILM = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"   # как в filters/shared_model.py
WHICH = "e5"


def load_minilm(threads: int, folder: str):
    from fastembed import TextEmbedding
    own = os.path.join(folder, "models")
    tries = (("с диска сервиса", {"local_files_only": True}),
             ("из своей папки", {"cache_dir": own, "local_files_only": True}),
             ("скачана в свою папку", {"cache_dir": own}))
    last = None
    for name, kw in tries:
        try:
            m = TextEmbedding(MINILM, threads=threads, **kw)
            print(f"модель minilm: {name}")
            return m
        except Exception as e:                              # нет файлов — пробуем следующий способ
            last = e
    raise last


E5_FULL = "intfloat/multilingual-e5-large"                 # как backend e5_large в filters/e5_model.py (встроена в fastembed)


def load_e5_full(threads: int):
    os.environ.setdefault("HF_HUB_OFFLINE", "1")           # только файлы с диска
    from fastembed import TextEmbedding
    return TextEmbedding(E5_FULL, cache_dir=MODEL_DIR, threads=threads, local_files_only=True)


def load_model(threads: int):
    os.environ.setdefault("HF_HUB_OFFLINE", "1")           # только файлы с диска
    from fastembed import TextEmbedding
    try:
        known = {m.get("model") for m in TextEmbedding.list_supported_models()}
    except Exception:
        known = set()
    if MODEL not in known:
        from fastembed.common.model_description import ModelSource, PoolingType
        TextEmbedding.add_custom_model(model=MODEL, pooling=PoolingType.MEAN, normalization=True,
                                       sources=ModelSource(hf=MODEL), dim=DIM, model_file=MODEL_FILE)
    return TextEmbedding(MODEL, cache_dir=MODEL_DIR, threads=threads, local_files_only=True)


class Vectors:
    """Свой кеш векторов в своей папке (не кеш сервиса): тексты + матрица."""

    def __init__(self, folder: str, name: str = "l15_vectors.npz", dim: int = DIM):
        self.path = os.path.join(folder, name)
        self.idx, self.mat = {}, np.zeros((0, dim), dtype=np.float32)
        if os.path.exists(self.path):
            z = np.load(self.path, allow_pickle=False)
            texts, self.mat = [str(t) for t in z["texts"]], z["mat"].astype(np.float32)
            self.idx = {t: i for i, t in enumerate(texts)}
        self.new_texts, self.new_vecs = [], []

    def has(self, t: str) -> bool:
        return t in self.idx

    def add(self, t: str, v: np.ndarray):
        self.idx[t] = len(self.idx)
        self.new_texts.append(t)
        self.new_vecs.append(v.astype(np.float32))

    def flush(self):
        if not self.new_vecs:
            return
        self.mat = np.vstack([self.mat, np.vstack(self.new_vecs)])
        self.new_texts, self.new_vecs = [], []
        texts = [None] * len(self.idx)
        for t, i in self.idx.items():
            texts[i] = t
        tmp = self.path + ".tmp.npz"
        np.savez(tmp, texts=np.array(texts), mat=self.mat)
        os.replace(tmp, self.path)
        os.chmod(self.path, 0o640)

    def get(self, t: str) -> np.ndarray:
        i = self.idx[t]
        if i < len(self.mat):
            return self.mat[i]
        return self.new_vecs[i - len(self.mat)]


def main(argv) -> int:
    if len(argv) < 3:
        print(__doc__)
        return 2
    spec = json.load(open(argv[1], encoding="utf-8"))
    folder = argv[2]
    threads = int(argv[3]) if len(argv) > 3 else 1
    global WHICH
    WHICH = argv[4] if len(argv) > 4 else "e5"
    if WHICH not in ("e5", "minilm", "e5full"):
        print("модель: e5, minilm или e5full")
        return 2
    prefix = "" if WHICH == "minilm" else PREFIX
    items = spec["items"]
    need = []
    for x in items:
        need += [x["seed"].lower()] + (x.get("targets") or x["seed_words"]) + x["words"] + x.get("bigrams", []) + [k.lower() for k in x["keys"]]
    need = list(dict.fromkeys(need))
    vec = Vectors(folder) if WHICH == "e5" else (Vectors(folder, "l15_vectors_minilm.npz", 384) if WHICH == "minilm"
                                                 else Vectors(folder, "l15_vectors_e5full.npz", DIM))
    todo = [t for t in need if not vec.has(t)]
    print(f"{L15_EMBED_EN_BUILD}: модель {WHICH}, текстов {len(need)}, уже посчитано {len(need) - len(todo)}, считать {len(todo)}, потоков {threads}")
    t0 = time.time()
    global PHASE
    if todo:
        PHASE = "load"
        model = load_model(threads) if WHICH == "e5" else (load_minilm(threads, folder) if WHICH == "minilm" else load_e5_full(threads))
        PHASE = "embed"
        print(f"модель загружена за {time.time() - t0:.1f} с")
        t1 = time.time()
        for n, t in enumerate(todo, 1):
            v = np.asarray(list(model.embed([prefix + t]))[0], dtype=np.float32)
            nv = float(np.linalg.norm(v))
            vec.add(t, v / nv if nv > 0 else v)
            if n % 500 == 0:
                vec.flush()
                print(f"  посчитано {n} из {len(todo)} за {time.time() - t1:.0f} с")
        vec.flush()
        print(f"векторы: {len(todo)} за {time.time() - t1:.1f} с ({(time.time() - t1) / len(todo) * 1000:.0f} мс на текст)")

    PHASE = "report"
    tag = {"e5": "", "minilm": "m", "e5full": "f"}[WHICH]   # строки второй модели: Wm / Km / #Sm; полной e5: Wf / Kf / #Sf

    def line(kind, slug, salt, text, S):
        c = S @ vec.get(text.lower())
        print(kind + tag, slug, h12(salt, text), " ".join(str(int(round(float(x) * 1000))) for x in c))

    for x in items:
        tg = x.get("targets") or x["seed_words"]
        S = np.vstack([vec.get(w) for w in tg] + [vec.get(x["seed"].lower())])
        print(f"#S{tag} {x['slug']} | цели: {' ; '.join(tg)} | + сид целиком | слов {len(x['words'])}, пар {len(x.get('bigrams', []))}, ключей {len(x['keys'])}")
        print("#SS" + tag, x["slug"], " ".join(" ".join(str(int(round(float(v) * 1000))) for v in row) for row in (S @ S.T)))
        for w in x["words"]:
            line("W", x["slug"], x["salt"], w, S)
        for b in x.get("bigrams", []):
            line("B", x["slug"], x["salt"], b, S)
        for k in x["keys"]:
            line("K", x["slug"], x["salt"], k, S)
    print(f"готово за {time.time() - t0:.1f} с")
    return 0


if __name__ == "__main__":
    try:
        code = main(sys.argv)
    except Exception as e:                                 # текст ошибки может содержать ключ — в открытый журнал его не пишем
        import traceback
        where = " <- ".join(f"{os.path.basename(f.filename)}:{f.lineno} {f.name}" for f in traceback.extract_tb(e.__traceback__)[-6:])
        print(f"ОШИБКА на шаге {PHASE}: {type(e).__name__} | {where}")
        if PHASE == "load":                                # при загрузке модели ключей в сообщении быть не может
            print(str(e)[:600])
        code = 1
    raise SystemExit(code)
