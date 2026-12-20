"""
l15_embed_any_en.py — замер близости для английского L1.5 на других моделях векторов (сравнение с MiniLM).

Запускается интерпретатором сервиса (в нём есть onnxruntime, tokenizers, huggingface_hub, numpy), но у сервиса
ничего не меняет: модель скачивается в свою папку ПАПКА_КЕША/models_any, векторы пишутся туда же рядом.
Модель считается напрямую через onnxruntime: токенизатор из tokenizer.json, по одному тексту за раз, нормировка.
Способ свёртки (среднее, первый или последний токен) берётся из описания модели (1_Pooling/config.json),
если модель сама не отдаёт готовый вектор (выход sentence_embedding).

На экран — только отпечатки и числа (как parser/l15_embed_en.py); строки помечены именем модели: W@имя, B@имя, K@имя.

  <python сервиса> parser/l15_embed_any_en.py СПИСОК.json ПАПКА_КЕША ПОТОКОВ ИМЯ_МОДЕЛИ
  <python сервиса> parser/l15_embed_any_en.py --list
"""
import json
import os
import resource
import sys
import time

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import l15_embed_en as E   # noqa: E402  (кеш векторов и отпечатки — общие)

L15_EMBED_ANY_EN_BUILD = "l15_embed_any_en_0.2"
STS = "task: sentence similarity | query: "                # подсказка EmbeddingGemma для сравнения двух текстов
INSTR = "Instruct: Retrieve semantically similar text.\nQuery: "   # подсказка «instruct»-моделей для того же

# имя → откуда брать и как считать. pool: auto (по описанию модели) | mean | cls | last
MODELS = {
    "minilm-en":   {"repo": "sentence-transformers/all-MiniLM-L12-v2", "pool": "mean", "prefix": ""},
    "leaf-mt":     {"repo": "MongoDB/mdbr-leaf-mt", "pool": "auto", "prefix": ""},
    "bekko-25m":   {"repo": "hotchpotch/bekko-embedding-v1-a25m", "pool": "auto", "prefix": ""},
    "granite-97m": {"repo": "ibm-granite/granite-embedding-97m-multilingual-r2", "pool": "auto", "prefix": ""},
    "mpnet-en":    {"repo": "sentence-transformers/all-mpnet-base-v2", "pool": "mean", "prefix": ""},
    "mpnet-para":  {"repo": "sentence-transformers/paraphrase-multilingual-mpnet-base-v2", "pool": "mean", "prefix": ""},
    "gte-mb":      {"repo": "Alibaba-NLP/gte-multilingual-base", "pool": "cls", "prefix": ""},
    "arctic-m2":   {"repo": "Snowflake/snowflake-arctic-embed-m-v2.0", "pool": "cls", "prefix": "query: "},
    "gemma-300m":  {"repo": "onnx-community/embeddinggemma-300m-ONNX", "pool": "auto", "prefix": STS},
    "gemma-2":     {"repo": "onnx-community/embeddinggemma-2-ONNX", "pool": "auto", "prefix": STS},
    "e5-instruct": {"repo": "intfloat/multilingual-e5-large-instruct", "pool": "mean", "prefix": INSTR},
    "bge-m3":      {"repo": "BAAI/bge-m3", "pool": "cls", "prefix": ""},
    "qwen3-0.6b":  {"repo": "onnx-community/Qwen3-Embedding-0.6B-ONNX", "pool": "last", "prefix": INSTR},
    # вторая волна (20.12.2026): модели, обученные на перефразах, английские и свежие малые модели
    "minilm-para-fp32":   {"repo": "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2", "pool": "mean", "prefix": ""},
    "minilm-para-en":     {"repo": "sentence-transformers/paraphrase-MiniLM-L12-v2", "pool": "mean", "prefix": ""},
    "mpnet-para-en":      {"repo": "sentence-transformers/paraphrase-mpnet-base-v2", "pool": "mean", "prefix": ""},
    "distilroberta-para": {"repo": "sentence-transformers/paraphrase-distilroberta-base-v2", "pool": "mean", "prefix": ""},
    "gist-small":         {"repo": "avsolatorio/GIST-small-Embedding-v0", "pool": "auto", "prefix": ""},
    "bge-small-en":       {"repo": "BAAI/bge-small-en-v1.5", "pool": "cls", "prefix": ""},
    "e5-small":           {"repo": "intfloat/multilingual-e5-small", "pool": "mean", "prefix": "query: "},
    "leaf-ir":            {"repo": "MongoDB/mdbr-leaf-ir", "pool": "auto", "prefix": ""},
    "bekko-8m":           {"repo": "hotchpotch/bekko-embedding-v1-a8m", "pool": "auto", "prefix": ""},
    "ogma-small":         {"repo": "axiotic/ogma-small", "pool": "auto", "prefix": ""},
    "granite-small-en":   {"repo": "ibm-granite/granite-embedding-small-english-r2", "pool": "auto", "prefix": ""},
    "granite-en":         {"repo": "ibm-granite/granite-embedding-english-r2", "pool": "auto", "prefix": ""},
    "gte-modernbert":     {"repo": "Alibaba-NLP/gte-modernbert-base", "pool": "cls", "prefix": ""},
    "mxbai-large":        {"repo": "mixedbread-ai/mxbai-embed-large-v1", "pool": "cls", "prefix": ""},
    "arctic-l2":          {"repo": "Snowflake/snowflake-arctic-embed-l-v2.0", "pool": "cls", "prefix": "query: "},
    "nomic-v2":           {"repo": "nomic-ai/nomic-embed-text-v2-moe", "pool": "mean", "prefix": "search_query: "},
    "harrier-270m":       {"repo": "microsoft/harrier-oss-v1-270m", "pool": "auto", "prefix": INSTR},
    "elephant-small":     {"repo": "llm-semantic-router/elephant-embeddings-v1-text-small", "pool": "auto", "prefix": ""},
    "kalm-mini":          {"repo": "KaLM-Embedding/KaLM-embedding-multilingual-mini-instruct-v2.5", "pool": "auto", "prefix": INSTR},
}
PHASE = "start"


def pick_onnx(files):
    """Файл модели без квантования: onnx/model.onnx, иначе model.onnx, иначе первый подходящий .onnx."""
    onnx = [f for f in files if f.endswith(".onnx")]
    for want in ("onnx/model.onnx", "model.onnx"):
        if want in onnx:
            return want
    plain = [f for f in onnx if not any(x in f.lower() for x in ("quant", "int8", "uint8", "q4", "q8", "fp16", "bnb", "o1", "o2", "o3", "o4", "qint"))]
    return (sorted(plain, key=len) or sorted(onnx, key=len) or [None])[0]


def fetch(repo: str, folder: str):
    from huggingface_hub import HfApi, snapshot_download
    api = HfApi()
    info = api.model_info(repo)
    files = [s.rfilename for s in info.siblings]
    onnx = pick_onnx(files)
    if not onnx:
        raise RuntimeError("в описании модели нет файла .onnx")
    data = [f for f in files if f != onnx and f.startswith(onnx)]   # веса отдельным файлом: model.onnx_data, model.onnx.data
    small = [f for f in files if f in ("tokenizer.json", "modules.json", "config.json", "1_Pooling/config.json",
                                       "config_sentence_transformers.json", "sentence_bert_config.json")]
    if "tokenizer.json" not in small:
        raise RuntimeError("в описании модели нет tokenizer.json")
    path = snapshot_download(repo, allow_patterns=[onnx] + data + small, cache_dir=os.path.join(folder, "models_any"))
    lic = getattr(info.card_data, "license", None) if info.card_data else None
    size = sum(os.path.getsize(os.path.join(path, f)) for f in [onnx] + data) // (1024 * 1024)
    return path, onnx, {"license": lic, "onnx": onnx, "size_mb": size, "modules": "modules.json" in small}


def pooling_of(path: str, declared: str) -> str:
    if declared != "auto":
        return declared
    p = os.path.join(path, "1_Pooling", "config.json")
    if os.path.exists(p):
        c = json.load(open(p, encoding="utf-8"))
        if c.get("pooling_mode_cls_token"):
            return "cls"
        if c.get("pooling_mode_lasttoken"):
            return "last"
    return "mean"


def has_dense(path: str) -> bool:
    p = os.path.join(path, "modules.json")
    if not os.path.exists(p):
        return False
    return any("Dense" in str(m.get("type", "")) for m in json.load(open(p, encoding="utf-8")))


class Model:
    def __init__(self, path: str, onnx: str, pool: str, threads: int):
        import onnxruntime as ort
        from tokenizers import Tokenizer
        so = ort.SessionOptions()
        so.intra_op_num_threads = threads
        so.inter_op_num_threads = 1
        self.sess = ort.InferenceSession(os.path.join(path, onnx), so, providers=["CPUExecutionProvider"])
        self.tok = Tokenizer.from_file(os.path.join(path, "tokenizer.json"))
        self.tok.no_padding()
        self.tok.enable_truncation(max_length=128)
        self.inputs = [i.name for i in self.sess.get_inputs()]
        self.outputs = [o.name for o in self.sess.get_outputs()]
        # Прочие входы (с версии 0.2): номера позиций — по порядку; «память» прошлых шагов и поля для картинок, видео
        # и звука — пустые (нулевой длины): мы подаём только текст и только один раз.
        kinds = {"tensor(float)": np.float32, "tensor(float16)": np.float16, "tensor(int64)": np.int64,
                 "tensor(int32)": np.int32, "tensor(bool)": np.bool_, "tensor(double)": np.float64}
        self.extra = {}
        for i in self.sess.get_inputs():
            if i.name in ("input_ids", "attention_mask", "token_type_ids", "position_ids"):
                continue
            if i.type not in kinds:
                raise RuntimeError(f"вход {i.name} неизвестного вида {i.type}")
            shape = [d if isinstance(d, int) else (1 if n == 0 else 0) for n, d in enumerate(i.shape)]
            self.extra[i.name] = np.zeros(shape, dtype=kinds[i.type])
        self.ready = next((n for n in ("sentence_embedding", "dense_vecs") if n in self.outputs), None)
        self.pool = pool
        if not self.ready and has_dense(path):
            raise RuntimeError("у модели есть отдельный слой Dense, а готового вектора файл не отдаёт")

    def embed(self, text: str) -> np.ndarray:
        enc = self.tok.encode(text)
        ids = np.asarray([enc.ids], dtype=np.int64)
        feed = {"input_ids": ids}
        if "attention_mask" in self.inputs:
            feed["attention_mask"] = np.ones_like(ids)
        if "token_type_ids" in self.inputs:
            feed["token_type_ids"] = np.zeros_like(ids)
        if "position_ids" in self.inputs:
            feed["position_ids"] = np.arange(ids.shape[1], dtype=np.int64)[None, :]
        feed.update(self.extra)
        if self.ready:
            v = self.sess.run([self.ready], feed)[0][0]
        else:
            name = "last_hidden_state" if "last_hidden_state" in self.outputs else self.outputs[0]
            h = self.sess.run([name], feed)[0][0]          # [токены, размерность]
            v = h[0] if self.pool == "cls" else (h[-1] if self.pool == "last" else h.mean(axis=0))
        v = np.asarray(v, dtype=np.float32).reshape(-1)
        n = float(np.linalg.norm(v))
        return v / n if n > 0 else v


def main(argv) -> int:
    global PHASE
    if len(argv) >= 2 and argv[1] == "--list":
        print(" ".join(MODELS))
        return 0
    if len(argv) < 5 or argv[4] not in MODELS:
        print(__doc__)
        return 2
    spec = json.load(open(argv[1], encoding="utf-8"))
    folder, threads, name = argv[2], int(argv[3]), argv[4]
    cfg = MODELS[name]
    items = spec["items"]
    need = []
    for x in items:
        need += [x["seed"].lower()] + (x.get("targets") or x["seed_words"]) + x["words"] + x.get("bigrams", []) + [k.lower() for k in x["keys"]]
    need = list(dict.fromkeys(need))
    t0 = time.time()
    PHASE = "load"
    path, onnx, meta = fetch(cfg["repo"], folder)
    pool = pooling_of(path, cfg["pool"])
    model = Model(path, onnx, pool, threads)
    probe = model.embed(cfg["prefix"] + "test")
    dim = int(probe.shape[0])
    print(f"#M {name} | {cfg['repo']} | лицензия {meta['license']} | файл {meta['onnx']} {meta['size_mb']} МБ | "
          f"вектор {dim} | свёртка {'готовый вектор' if model.ready else pool} | загрузка {time.time() - t0:.0f} с")
    vec = E.Vectors(folder, f"l15_vectors_any_{name}.npz", dim)
    todo = [t for t in need if not vec.has(t)]
    PHASE = "embed"
    t1 = time.time()
    for n, t in enumerate(todo, 1):
        vec.add(t, model.embed(cfg["prefix"] + t))
        if n % 500 == 0:
            vec.flush()
    vec.flush()
    ms = (time.time() - t1) / max(len(todo), 1) * 1000
    print(f"#T {name} | текстов {len(need)}, посчитано {len(todo)} | {ms:.0f} мс на текст, потоков {threads} | "
          f"память процесса {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024} МБ")
    PHASE = "report"
    tag = "@" + name
    for x in items:
        tg = x.get("targets") or x["seed_words"]
        S = np.vstack([vec.get(w) for w in tg] + [vec.get(x["seed"].lower())])
        print(f"#S{tag} {x['slug']} | цели: {' ; '.join(tg)} | + сид целиком | слов {len(x['words'])}, пар {len(x.get('bigrams', []))}, ключей {len(x['keys'])}")
        for kind, texts in (("W", x["words"]), ("B", x.get("bigrams", [])), ("K", x["keys"])):
            for t in texts:
                c = S @ vec.get(t.lower())
                print(kind + tag, x["slug"], E.h12(x["salt"], t), " ".join(str(int(round(float(v) * 1000))) for v in c))
    return 0


if __name__ == "__main__":
    try:
        code = main(sys.argv)
    except Exception as e:                                 # текст ошибки при расчёте может содержать ключ — его не печатаем
        import traceback
        where = " <- ".join(f"{os.path.basename(f.filename)}:{f.lineno} {f.name}" for f in traceback.extract_tb(e.__traceback__)[-4:])
        name = sys.argv[4] if len(sys.argv) > 4 else "?"
        print(f"#E {name} | шаг {PHASE} | {type(e).__name__} | {where}")
        if PHASE == "load":
            print(f"#E {name} | {' '.join(str(e).split())[:400]}")
        code = 1
    raise SystemExit(code)
