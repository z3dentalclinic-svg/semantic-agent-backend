"""
Проверка сервера: всё ли, от чего зависит бэкенд, на месте и работает.
Ничего не меняет. Секреты не печатает — только имена переменных и статусы.

Запуск на сервере (через ops/probe.sh — в окружении сервиса, от пользователя fgs):
    python ops/probe.py [--models] [--main]
      --models  загрузить модели эмбеддингов (MiniLM, e5) и посчитать контрольные векторы
      --main    импортировать main.py целиком (поднимает всё приложение во втором процессе)
Итог: строки OK/FAIL/WARN по каждому пункту и сводка в конце; код выхода 1, если есть FAIL.
"""
import hashlib
import importlib
import json
import os
import pkgutil
import platform
import sqlite3
import subprocess
import sys
import time
import traceback
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
os.chdir(ROOT)
DATA = "/var/data"

RESULTS = []


def rec(status, name, detail=""):
    RESULTS.append((status, name))
    print(f"{status:4} | {name}" + (f" | {detail}" if detail else ""), flush=True)


def check(name, fn):
    t0 = time.time()
    try:
        detail = fn()
        rec("OK", name, f"{detail}  ({time.time() - t0:.1f}s)" if detail is not None else f"({time.time() - t0:.1f}s)")
    except Warning as w:
        rec("WARN", name, str(w))
    except Exception as e:  # noqa: BLE001
        rec("FAIL", name, f"{type(e).__name__}: {e}")
        tb = traceback.format_exc().strip().splitlines()
        print("       " + "\n       ".join(tb[-6:]), flush=True)


def section(title):
    print(f"\n== {title} ==", flush=True)


def sha256(path, limit=None):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(1 << 20)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


# ─── 1. Среда ────────────────────────────────────────────────────────────────
def s_runtime():
    section("среда")
    rec("OK", "python", sys.version.split()[0] + " " + platform.machine())
    check("pip check (совместимость пакетов)", lambda: subprocess.run(
        [sys.executable, "-m", "pip", "check"], capture_output=True, text=True, check=True).stdout.strip())
    freeze = subprocess.run([sys.executable, "-m", "pip", "freeze"], capture_output=True, text=True).stdout
    pk = sorted(l for l in freeze.splitlines() if l.strip())
    rec("OK", "pip freeze", f"{len(pk)} пакетов, sha={hashlib.sha256(chr(10).join(pk).encode()).hexdigest()[:12]}")
    print("       " + "\n       ".join(pk), flush=True)


# ─── 2. Переменные окружения (только имена) ─────────────────────────────────
EXPECTED_ENV = [
    # нужны для работы
    "GEMINI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "PROXY_POOL",
    "ACCESS_OWNER_KEY", "GOOGLE_CLIENT_ID",
    # модули, которые без ключей просто выключаются
    "DEEPSEEK_API_KEY", "GOOGLE_PROXY_URL", "INFIX_PROXY_CHROME", "INFIX_PROXY_FF",
    "PADDLE_API_KEY", "PADDLE_CLIENT_TOKEN", "PADDLE_PRICES", "PADDLE_WEBHOOK_SECRET",
    "GOOGLE_ADS_CLIENT_ID", "GOOGLE_ADS_CLIENT_SECRET", "GOOGLE_ADS_CUSTOMER_ID",
    "GOOGLE_ADS_LOGIN_CUSTOMER_ID", "GOOGLE_ADS_REFRESH_TOKEN",
    "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "ACCESS_LOCKDOWN", "ACCESS_OPEN_PATHS",
]


def s_env():
    section("переменные окружения (только имена)")
    present = sorted(k for k in os.environ if k.isupper() and k not in (
        "HOME", "PATH", "LANG", "USER", "LOGNAME", "SHELL", "INVOCATION_ID", "JOURNAL_STREAM",
        "SYSTEMD_EXEC_PID", "PWD", "TERM", "MANAGERPID", "LISTEN_FDS", "LISTEN_PID"))
    rec("OK", "заданы", ", ".join(present) or "—")
    for k in EXPECTED_ENV[:6]:
        rec("OK" if os.environ.get(k, "").strip() else "FAIL", f"env {k}")
    missing_opt = [k for k in EXPECTED_ENV[6:] if not os.environ.get(k, "").strip()]
    if missing_opt:
        rec("WARN", "необязательные не заданы", ", ".join(missing_opt))
    pool = [p for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
    rec("OK" if pool else "FAIL", "PROXY_POOL", f"{len(pool)} адресов")


# ─── 3. Данные ──────────────────────────────────────────────────────────────
REPO_DATA = ["brands.json", "retailers.json", "districts.json", "cis_extended_cities..json",
             "rwn_synonyms.json.gz", "rwn_cohyponyms.json.gz", "rwn_meta.json.gz", "utils/geo_uule.json"]


def s_data():
    section("данные в репозитории")
    import gzip
    for f in REPO_DATA:
        def _f(f=f):
            p = os.path.join(ROOT, f)
            if f.endswith(".gz"):
                with gzip.open(p, "rt", encoding="utf-8") as fh:
                    n = len(json.load(fh))
            else:
                with open(p, encoding="utf-8") as fh:
                    n = len(json.load(fh))
            return f"{os.path.getsize(p) / 1e6:.1f} MB, {n} записей, sha={sha256(p)[:12]}"
        check(f, _f)

    section(f"данные на диске {DATA}")
    if not os.path.isdir(DATA):
        rec("FAIL", DATA, "папки нет")
        return
    total = 0
    for dp, _dn, fns in os.walk(DATA):
        for fn in sorted(fns):
            total += os.path.getsize(os.path.join(dp, fn))
    rec("OK", "объём", f"{total / 1e6:.0f} MB")
    for fn in sorted(os.listdir(DATA)):
        p = os.path.join(DATA, fn)
        if os.path.isdir(p):
            n = sum(len(f) for _, _, f in os.walk(p))
            rec("OK", f"папка {fn}", f"{n} файлов")
    geo = os.environ.get("GEO_SQLITE_PATH", f"{DATA}/geo.sqlite")
    for db in sorted({geo} | {os.path.join(DATA, f) for f in os.listdir(DATA) if f.endswith(".sqlite")}):
        def _db(db=db):
            if not os.path.exists(db):
                raise FileNotFoundError(db)
            con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
            qc = con.execute("PRAGMA quick_check").fetchone()[0]
            tabs = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
            counts = {t: con.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0] for t in tabs}
            con.close()
            if qc != "ok":
                raise RuntimeError(f"quick_check: {qc}")
            return f"{os.path.getsize(db) / 1e6:.0f} MB, integrity ok, строки: {counts}"
        check(f"sqlite {os.path.basename(db)}", _db)


# ─── 4. Импорт всех модулей ─────────────────────────────────────────────────
SKIP_MODULES = {"free_time_final"}  # отдельный скрипт, не часть сервиса


def s_imports():
    section("импорт модулей проекта")
    mods = ["databases", "google_ads_service", "embedded_cities"]
    for pkg in ("config", "geo", "filters", "parser", "utils", "clustering_test"):
        mods.append(pkg)
        for m in pkgutil.iter_modules([os.path.join(ROOT, pkg)]):
            mods.append(f"{pkg}.{m.name}")
    for m in mods:
        if m.split(".")[-1] in SKIP_MODULES:
            continue
        check(f"import {m}", lambda m=m: importlib.import_module(m) and None)


# ─── 5. Языковые ресурсы ────────────────────────────────────────────────────
def s_nlp():
    section("языковые ресурсы")

    def _nltk():
        import nltk
        from nltk.corpus import stopwords
        from nltk.stem import SnowballStemmer
        for res in ("tokenizers/punkt", "corpora/stopwords"):
            nltk.data.find(res)
        return f"stopwords ru={len(stopwords.words('russian'))}, stem('ремонтировать')={SnowballStemmer('russian').stem('ремонтировать')}"
    check("nltk punkt + stopwords", _nltk)

    def _morph():
        import pymorphy3
        ru = pymorphy3.MorphAnalyzer(lang="ru").parse("пылесосов")[0]
        uk = pymorphy3.MorphAnalyzer(lang="uk").parse("ремонту")[0]
        return f"ru: пылесосов→{ru.normal_form} {ru.tag.POS}; uk: ремонту→{uk.normal_form}"
    check("pymorphy3 ru + uk", _morph)

    def _natasha():
        from natasha import Segmenter, NewsEmbedding, NewsNERTagger, Doc
        doc = Doc("Доставка цветов в Киеве и Днепре")
        doc.segment(Segmenter())
        doc.tag_ner(NewsNERTagger(NewsEmbedding()))
        return "NER: " + ", ".join(f"{s.text}/{s.type}" for s in doc.spans)
    check("natasha NER", _natasha)

    def _geonames():
        import geonamescache
        return f"cities={len(geonamescache.GeonamesCache(min_city_population=1000).get_cities())}"
    check("geonamescache cities1000", _geonames)

    def _babel():
        from babel import Locale
        return f"ru: DE→{Locale('ru').territories['DE']}"
    check("babel", _babel)


# ─── 6. Модели эмбеддингов ──────────────────────────────────────────────────
PROBE_TEXTS = ["ремонт пылесосов днепр", "доставка цветов киев", "имплантация зубов цена"]


def _vec_sig(vecs):
    import numpy as np
    out = []
    for v in vecs:
        v = np.asarray(v, dtype="float64")
        out.append(f"|v|={np.linalg.norm(v):.4f} v[:3]={[round(float(x), 4) for x in v[:3]]}")
    return "; ".join(out)


def s_models():
    section("модели эмбеддингов")

    def _minilm():
        from filters import shared_model
        m = shared_model.get_embedding_model()
        if m is None:
            raise RuntimeError("get_embedding_model() вернул None")
        return _vec_sig(list(m.embed(PROBE_TEXTS)))
    check("MiniLM (L0, L2, CategoryMismatch)", _minilm)

    def _e5():
        from filters import e5_model
        m = e5_model.get_e5_model()
        if m is None:
            raise RuntimeError("get_e5_model() вернул None")
        if e5_model._E5_MODEL_NAME != e5_model._BACKEND_CONFIG[e5_model.EMBEDDING_BACKEND]["model_name"]:
            raise RuntimeError(f"загрузилась запасная модель {e5_model._E5_MODEL_NAME} вместо "
                               f"{e5_model._BACKEND_CONFIG[e5_model.EMBEDDING_BACKEND]['model_name']}")
        vecs = list(m.embed([f"query: {t}" for t in PROBE_TEXTS]))
        return f"{e5_model._E5_MODEL_NAME}, dim={len(vecs[0])}; " + _vec_sig(vecs)
    check("e5 (L1.5)", _e5)


# ─── 7. Внешние сервисы ─────────────────────────────────────────────────────
def _get(url, headers=None, proxy=None, timeout=20):
    handlers = [urllib.request.ProxyHandler({"http": proxy, "https": proxy})] if proxy else []
    opener = urllib.request.build_opener(*handlers)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", **(headers or {})})
    with opener.open(req, timeout=timeout) as r:
        return r.status, r.read()


def s_external():
    section("внешние сервисы (ключи проверяются бесплатными запросами — список моделей)")
    k = lambda n: os.environ.get(n, "").strip()  # noqa: E731
    keyed = [
        ("Gemini", "GEMINI_API_KEY", lambda: _get(f"https://generativelanguage.googleapis.com/v1beta/models?key={k('GEMINI_API_KEY')}&pageSize=200")),
        ("OpenAI", "OPENAI_API_KEY", lambda: _get("https://api.openai.com/v1/models", {"Authorization": f"Bearer {k('OPENAI_API_KEY')}"})),
        ("Anthropic", "ANTHROPIC_API_KEY", lambda: _get("https://api.anthropic.com/v1/models", {"x-api-key": k("ANTHROPIC_API_KEY"), "anthropic-version": "2023-06-01"})),
        ("DeepSeek", "DEEPSEEK_API_KEY", lambda: _get("https://api.deepseek.com/models", {"Authorization": f"Bearer {k('DEEPSEEK_API_KEY')}"})),
    ]
    for name, env, fn in keyed:
        if not k(env):
            rec("WARN", f"{name} API", f"{env} не задан")
            continue

        def _call(fn=fn):
            st, body = fn()
            data = json.loads(body)
            n = len(data.get("models") or data.get("data") or [])
            return f"HTTP {st}, моделей доступно: {n}"
        check(f"{name} API (ключ)", _call)

    public = [
        ("Google Autocomplete", "https://suggestqueries.google.com/complete/search?client=chrome&hl=ru&q=%D1%80%D0%B5%D0%BC%D0%BE%D0%BD%D1%82"),
        ("Yandex Speller", "https://speller.yandex.net/services/spellservice.json/checkText?text=%D0%B1%D1%83%D0%BA%D0%B2%D0%BE%D0%B5%D0%BB%D1%8C"),
        ("Yandex Suggest", "https://suggest.yandex.ru/suggest-ya.cgi?v=4&part=%D1%80%D0%B5%D0%BC%D0%BE%D0%BD%D1%82"),
        ("Курсы валют open.er-api.com", "https://open.er-api.com/v6/latest/USD"),
        ("Google OAuth (вход)", "https://oauth2.googleapis.com/tokeninfo?id_token=x"),
        ("HuggingFace (скачивание моделей)", "https://huggingface.co/api/models/morgendigital/multilingual-e5-large-quantized"),
        ("GitHub (деплой)", "https://github.com/z3dentalclinic-svg/semantic-agent-backend"),
    ]
    for name, url in public:
        def _pub(url=url):
            try:
                st, body = _get(url)
            except urllib.error.HTTPError as e:   # 4xx = сервис ответил, связь есть
                if e.code < 500:
                    return f"HTTP {e.code} (связь есть)"
                raise
            return f"HTTP {st}, {len(body)} байт"
        check(name, _pub)

    pool = [p.strip() for p in os.environ.get("PROXY_POOL", "").split(",") if p.strip()]
    extra = [("GOOGLE_PROXY_URL", k("GOOGLE_PROXY_URL")), ("INFIX_PROXY_CHROME", k("INFIX_PROXY_CHROME")),
             ("INFIX_PROXY_FF", k("INFIX_PROXY_FF"))]
    targets = [(f"PROXY_POOL[{i}]", p) for i, p in enumerate(pool)] + [(n, p) for n, p in extra if p]
    ok, bad = 0, []
    for name, p in targets:
        try:
            st, body = _get("https://suggestqueries.google.com/complete/search?client=chrome&hl=ru&q=%D1%80%D0%B5%D0%BC%D0%BE%D0%BD%D1%82",
                            proxy=p, timeout=15)
            json.loads(body.decode("utf-8", "replace"))
            ok += 1
        except Exception as e:  # noqa: BLE001
            bad.append(f"{name}: {type(e).__name__} {str(e)[:60]}")
    if targets:
        rec("OK" if not bad else ("WARN" if ok else "FAIL"), "прокси → Google Autocomplete",
            f"работают {ok} из {len(targets)}" + (("; не работают: " + "; ".join(bad[:10])) if bad else ""))


def s_main():
    section("приложение целиком (import main во втором процессе)")
    check("import main", lambda: (importlib.import_module("main"), None)[1])


if __name__ == "__main__":
    t_all = time.time()
    s_runtime()
    s_env()
    s_data()
    s_imports()
    s_nlp()
    s_external()
    if "--models" in sys.argv:
        s_models()
    if "--main" in sys.argv:
        s_main()
    fails = [n for s, n in RESULTS if s == "FAIL"]
    warns = [n for s, n in RESULTS if s == "WARN"]
    print(f"\n== ИТОГ: OK {sum(1 for s, _ in RESULTS if s == 'OK')}, WARN {len(warns)}, FAIL {len(fails)}, {time.time() - t_all:.0f}s ==")
    for n in fails:
        print(f"FAIL: {n}")
    sys.exit(1 if fails else 0)
