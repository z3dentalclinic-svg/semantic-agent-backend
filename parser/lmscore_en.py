"""
LM-score EN v0.2 — математический признак «склейка или живая фраза» по открытой матрице языковой модели
(0.1 — GPT-2; 0.2 — Llama 3.2 1B по решению Andrew 10.12.2026 11:43, GPT-2 для этой задачи слабая).

Решение Andrew 10.12.2026 (11:32–11:34): модели ничего не спрашиваем и текст не генерируем — берём открытую матрицу
(веса) и снимаем вероятности следующего токена; матрица лежит на нашем сервере, после первой загрузки — никаких
внешних обращений. Отдельный модуль: парсеры и фильтры не меняются.

Модель: Llama 3.2 1B в формате ONNX (onnxruntime уже стоит на сервере ради fastembed), 8-битная версия ~1.2 ГБ
(репозиторий и имена файлов — проверить на сервере при первой загрузке; LM_MODEL_REPO меняет модель без правки кода).
Первый вызов скачивает её с Hugging Face в LM_MODEL_DIR (по умолчанию /var/data/models/gpt2-onnx), дальше читает
с диска.

Что считаем для ключа «w1 w2 … wn» (по словам):
  • lp_total — сумма log-вероятностей токенов ключа после начала текста;
  • для каждого стыка i (левая часть w1..wi, правая wi+1..wn):
        lift_i = max по связке c ∈ {"", "in", "for", "near"}  [ log P(правая | левая + c) − log P(правая | c) ]
    — насколько левая часть делает правую вероятнее, чем сама по себе (взаимная информация по модели);
    связка выравнивает рубленый язык запросов: «iphone repair wexford» оценивается и как «iphone repair in wexford»;
  • weakest_lift — минимум lift по стыкам (самое слабое место ключа), weakest_at — где оно.
Склейка «наше начало + чужая концовка» даёт низкий weakest_lift на стыке; живой запрос — нет. Это признак для
формулы Байеса, не приговор.
"""

import math
import os
import threading
from typing import Dict, List, Optional, Sequence, Tuple

# LMSCORE_BUILD = "lmscore_en_0.1"   # GPT-2
LMSCORE_BUILD = "lmscore_en_0.2"     # Llama 3.2 1B (решение Andrew 10.12 11:43), любая ONNX-модель-декодер
# REPO_ID = os.getenv("LM_MODEL_REPO", "Xenova/gpt2")
# MODEL_DIR = os.getenv("LM_MODEL_DIR", "/var/data/models/gpt2-onnx")
# ONNX_CANDIDATES = ("onnx/decoder_model_quantized.onnx", "onnx/model_quantized.onnx",
#                    "onnx/decoder_model.onnx", "onnx/model.onnx")
REPO_ID = os.getenv("LM_MODEL_REPO", "onnx-community/Llama-3.2-1B")
MODEL_DIR = os.getenv("LM_MODEL_DIR", "/var/data/models/llama32-1b-onnx")
# первая найденная: 8-бит (точность почти как у полной), затем 4-бит, затем полная
ONNX_CANDIDATES = ("onnx/model_int8.onnx", "onnx/model_quantized.onnx", "onnx/model_q4.onnx",
                   "onnx/decoder_model_quantized.onnx", "onnx/model_fp16.onnx", "onnx/model.onnx",
                   "onnx/decoder_model.onnx")
CONNECTORS = ("", "in", "for", "near")
# BOS_ID = 50256                                    # <|endoftext|> у GPT-2
BOS_ID = 50256                                    # запасной; настоящий берётся из словаря модели в load()
BOS_TOKENS = ("<|begin_of_text|>", "<s>", "<|endoftext|>")
BATCH = 16

_lock = threading.Lock()
_model: Dict[str, object] = {"session": None, "tokenizer": None, "bos": BOS_ID, "file": None, "error": None}


def _fetch() -> Tuple[str, str]:
    """Скачать ONNX и tokenizer.json в MODEL_DIR (один раз). → (путь к onnx, путь к tokenizer)."""
    from huggingface_hub import hf_hub_download, list_repo_files
    os.makedirs(MODEL_DIR, exist_ok=True)
    files = set(list_repo_files(REPO_ID))
    onnx_name = next((c for c in ONNX_CANDIDATES if c in files), None)
    if onnx_name is None:
        raise RuntimeError(f"в {REPO_ID} нет ни одного из {ONNX_CANDIDATES}")
    onnx_path = hf_hub_download(REPO_ID, onnx_name, local_dir=MODEL_DIR)
    if onnx_name + "_data" in files:                 # большие модели хранят веса отдельным файлом рядом
        hf_hub_download(REPO_ID, onnx_name + "_data", local_dir=MODEL_DIR)
    tok_path = hf_hub_download(REPO_ID, "tokenizer.json", local_dir=MODEL_DIR)
    return onnx_path, tok_path


def _local() -> Optional[Tuple[str, str]]:
    tok = os.path.join(MODEL_DIR, "tokenizer.json")
    for c in ONNX_CANDIDATES:
        p = os.path.join(MODEL_DIR, c)
        if os.path.exists(p) and os.path.exists(tok):
            return p, tok
    return None


def load(download: bool = True) -> Dict[str, object]:
    """Загрузить модель в память (с диска; если на диске нет и download — сначала скачать)."""
    with _lock:
        if _model["session"] is not None:
            return _model
        try:
            paths = _local() or (_fetch() if download else None)
            if paths is None:
                raise RuntimeError("модели нет на диске")
            import onnxruntime as ort
            from tokenizers import Tokenizer
            so = ort.SessionOptions()
            so.intra_op_num_threads = int(os.getenv("LM_THREADS", "2"))
            tok = Tokenizer.from_file(paths[1])
            bos = next((tok.token_to_id(t) for t in BOS_TOKENS if tok.token_to_id(t) is not None), BOS_ID)
            _model.update(session=ort.InferenceSession(paths[0], so, providers=["CPUExecutionProvider"]),
                          tokenizer=tok, bos=bos, file=paths[0], error=None)
        except Exception as e:                       # noqa: BLE001
            _model["error"] = repr(e)
            raise
        return _model


def status() -> dict:
    loc = _local()
    return {"build": LMSCORE_BUILD, "repo": REPO_ID, "dir": MODEL_DIR, "on_disk": bool(loc),
            "file": loc[0] if loc else None, "size_mb": round(os.path.getsize(loc[0]) / 2 ** 20, 1) if loc else None,
            "loaded": _model["session"] is not None, "error": _model["error"]}


def _log_softmax_row(row) -> list:
    m = max(row)
    s = math.log(sum(math.exp(x - m) for x in row)) + m
    return [x - s for x in row]


def _seq_logprobs(seqs: List[List[int]], model=None) -> List[List[float]]:
    """log P(token_t | token_<t) для каждой последовательности (первый токен — BOS, для него значения нет)."""
    import numpy as np
    model = model or load()
    sess = model["session"]
    bos = model.get("bos", BOS_ID)
    inputs = sess.get_inputs()
    names = {i.name for i in inputs}
    out: List[List[float]] = []
    for b in range(0, len(seqs), BATCH):
        chunk = seqs[b:b + BATCH]
        L = max(len(s) for s in chunk)
        ids = np.full((len(chunk), L), bos, dtype=np.int64)
        mask = np.zeros((len(chunk), L), dtype=np.int64)
        for r, s in enumerate(chunk):
            ids[r, :len(s)] = s
            mask[r, :len(s)] = 1
        feed = {"input_ids": ids}
        if "attention_mask" in names:
            feed["attention_mask"] = mask
        if "position_ids" in names:
            feed["position_ids"] = np.tile(np.arange(L, dtype=np.int64), (len(chunk), 1))
        for i in inputs:                             # декодеры с кэшем (Llama и др.): пустой прошлый кэш
            if i.name.startswith("past_key_values") or i.name.startswith("past_"):
                shp = [len(chunk) if d0 == 0 else (0 if not isinstance(d, int) else d)
                       for d0, d in enumerate(i.shape)]
                dt = np.float16 if "float16" in i.type else np.float32
                feed[i.name] = np.zeros(shp, dtype=dt)
            elif i.name == "use_cache_branch":
                feed[i.name] = np.array([False])
        logits = sess.run(None, feed)[0]                       # [batch, L, vocab]
        lmax = logits.max(axis=-1, keepdims=True)
        logz = np.log(np.exp(logits - lmax).sum(axis=-1, keepdims=True)) + lmax
        logp = logits - logz
        for r, s in enumerate(chunk):
            out.append([float(logp[r, t - 1, s[t]]) for t in range(1, len(s))])
    return out


def _enc(tok, text: str) -> List[int]:
    return tok.encode(text, add_special_tokens=False).ids if text else []


def score_keys(keys: Sequence[str], connectors: Sequence[str] = CONNECTORS, model=None) -> List[dict]:
    """Признаки для списка ключей (ключ — строка из слов через пробел)."""
    model = model or load()
    tok = model["tokenizer"]
    # все нужные последовательности: (ключ целиком), (левая + связка + правая), (связка + правая) — уникальные
    req: Dict[Tuple[int, ...], int] = {}
    plan = []
    for k in keys:
        words = " ".join(str(k).lower().split()).split()
        bos = model.get("bos", BOS_ID)
        full = [bos] + _enc(tok, " " + " ".join(words))
        req.setdefault(tuple(full), len(req))
        splits = []
        for i in range(1, len(words)):
            left = _enc(tok, " " + " ".join(words[:i]))
            alts = []
            right = _enc(tok, " " + " ".join(words[i:]))
            for c in connectors:
                conn = _enc(tok, " " + c) if c else []
                # сравниваем вероятность только правой части (связка в счёт не идёт): P(правая | левая+связка)
                # против P(правая | связка) — связка лишь выравнивает рубленый язык запросов
                cond = tuple([bos] + left + conn + right)
                unc = tuple([bos] + conn + right)
                req.setdefault(cond, len(req))
                req.setdefault(unc, len(req))
                alts.append((c, cond, unc, len(right)))
            splits.append((i, alts))
        plan.append((k, words, tuple(full), splits))
    order = sorted(req, key=len)                                # похожая длина в одной пачке
    lps = _seq_logprobs([list(s) for s in order], model)
    lp = {s: v for s, v in zip(order, lps)}
    res = []
    for k, words, full, splits in plan:
        fl = lp[full]
        row = {"key": k, "words": len(words), "lp_total": round(sum(fl), 3),
               "lp_per_token": round(sum(fl) / max(len(fl), 1), 3), "splits": []}
        for i, alts in splits:
            best = None
            for c, cond, unc, n in alts:
                lift = sum(lp[cond][-n:]) - sum(lp[unc][-n:])
                if best is None or lift > best[1]:
                    best = (c, lift)
            row["splits"].append({"at": i, "left": " ".join(words[:i]), "right": " ".join(words[i:]),
                                  "connector": best[0], "lift": round(best[1], 3)})
        if row["splits"]:
            w = min(row["splits"], key=lambda x: x["lift"])
            row.update(weakest_lift=w["lift"], weakest_at=w["at"], weakest_right=w["right"])
        else:
            row.update(weakest_lift=None, weakest_at=None, weakest_right=None)
        res.append(row)
    return res
