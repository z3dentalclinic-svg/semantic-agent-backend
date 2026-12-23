#!/usr/bin/env bash
# Из чего складываются ~3,5 ГБ сервиса: загружает те же части ПО ОТДЕЛЬНОСТИ в своём процессе и меряет память.
# Сервис не трогает, файлы не меняет. Процесс замера ограничен 3 ГБ и не пользуется подкачкой: при нехватке падает он, а не сервис.
# Запуск: Actions → «Server task» → ветка en-prefilter → ops/mem_parts_en.sh
set -uo pipefail
APP=$(systemctl show -p WorkingDirectory --value fgs-backend); PY=/opt/fgs/venv/bin/python
PID=$(systemctl show -p MainPID --value fgs-backend)
[ -d "$APP" ] && [ -x "$PY" ] || { echo "не нашёл папку сервиса или python"; exit 1; }
ENVV=$(tr '\0' '\n' < "/proc/$PID/environ" 2>/dev/null | grep -E '^(GEOBASE_PATH|GEO_SQLITE_PATH|GEOBASE_OFF)=' | sed 's/^/-E /' | tr '\n' ' ')
avail() { awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; }
echo "до: доступно $(avail) МБ; сервис $(systemctl is-active fgs-backend)"
cat > /tmp/mem_parts_en.py <<'PY'
import sys, os, gc, time
sys.path.insert(0, os.getcwd())
import logging; logging.disable(logging.CRITICAL)
def rss():
    gc.collect(); return int(open('/proc/self/statm').read().split()[1]) * 4 // 1024
last = [rss()]
def step(name, fn):
    t = time.time()
    try: keep.append(fn()); err = ''
    except Exception as e: err = ' ошибка: ' + type(e).__name__
    r = rss(); print(f"  +{r-last[0]:5d} МБ  (всего {r:5d})  {time.time()-t:5.1f} с  {name}{err}", flush=True); last[0] = r
keep = []; part = sys.argv[1]
print(f"часть {part}: пустой python {last[0]} МБ")
if part == 'geo':
    def base():
        import fastapi, uvicorn, httpx, numpy; return 1
    step('веб-каркас (fastapi, httpx, numpy)', base)
    def ggf():
        import filters.geo_garbage_filter as g; return g
    step('гео-мусор: города geonamescache + districts.json', ggf)
    def cities():
        import main_like as m; return m
    def dbs():
        import filters.batch_post_filter as b
        from geo import geobase
        return b, geobase
    step('модуль батч-фильтра', dbs)
    def ci():
        from geo import geobase; return geobase.city_index(1000) if geobase.enabled() else 'нет базы'
    step('индекс городов общей гео-базы (от 1000 жителей)', ci)
    def l0():
        from geo import geobase
        from filters.batch_post_filter import _RU_LANG_AREA as Z
        return geobase.l0_geo_db(15000, Z)
    step('гео-словарь L0 (от 15 тыс.)', l0)
    def ds():
        from geo import districts as d; d.source(); d.countries('центр'); return d
    step('районы (geo/districts)', ds)
    def bpf():
        import filters.batch_post_filter as b, filters.geo_garbage_filter as g
        return b.BatchPostFilter(all_cities_global={}, forbidden_geo=set(), districts={}, population_threshold=5000, population_cache=dict(g._GEO_POPULATION_CACHE))
    step('батч-фильтр целиком (его индексы)', bpf)
    def fd():
        import filters.function_detectors as f; return f
    step('детекторы L0 (function_detectors)', fd)
elif part == 'words':
    import pymorphy3
    step('словарь pymorphy ru, 1-й', lambda: pymorphy3.MorphAnalyzer(lang='ru'))
    step('словарь pymorphy ru, 2-й', lambda: pymorphy3.MorphAnalyzer(lang='ru'))
    step('словарь pymorphy ru, 3-й', lambda: pymorphy3.MorphAnalyzer(lang='ru'))
    step('словарь pymorphy uk', lambda: pymorphy3.MorphAnalyzer(lang='uk'))
    def l15():
        import filters.l1_5_filter_v2 as l
        for n in ('_load_indexes', '_ensure_indexes', '_load_rwn', 'load_index', '_load_index'):
            f = getattr(l, n, None)
            if callable(f):
                try: f(); break
                except TypeError: f(os.getcwd()); break
        return l
    step('L1.5: словари RuWordNet', l15)
    def nat():
        from natasha import Segmenter, MorphVocab, NewsEmbedding, NewsNERTagger
        e = NewsEmbedding(); return Segmenter(), MorphVocab(), e, NewsNERTagger(e)
    step('Natasha', nat)
elif part == 'geonames':
    import geonamescache
    def g15():
        g = geonamescache.GeonamesCache(); return g, g.get_cities()
    step('geonamescache обычный, одна копия', g15)
    def g1():
        g = geonamescache.GeonamesCache(min_city_population=1000); return g, g.get_cities()
    step('geonamescache от 1000 жителей, одна копия', g1)
elif part == 'e5':
    from fastembed import TextEmbedding
    from fastembed.common.model_description import PoolingType, ModelSource
    step('библиотеки векторов', lambda: 1)
    def e5():
        n = 'morgendigital/multilingual-e5-large-quantized'
        TextEmbedding.add_custom_model(model=n, pooling=PoolingType.MEAN, normalization=True, sources=ModelSource(hf=n), dim=1024, model_file='onnx/model_quantized.onnx')
        return TextEmbedding(n, cache_dir='/var/data/models', threads=2, local_files_only=True)
    step('модель E5-large (сжатая), загрузка', e5)
    step('E5: расчёт 30 слов по одному', lambda: [list(keep[-1].embed([f'query: слово номер {i}'])) for i in range(30)] and None)
elif part == 'minilm':
    from fastembed import TextEmbedding
    step('библиотеки векторов', lambda: 1)
    step('модель MiniLM, загрузка', lambda: TextEmbedding('sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2', local_files_only=True))
    step('MiniLM: расчёт 30 фраз', lambda: list(keep[-1].embed([f'слово номер {i}' for i in range(30)])) and None)
PY
chmod 644 /tmp/mem_parts_en.py
for PART in geonames words geo e5 minilm; do
  A=$(avail); [ "$A" -lt 3300 ] && { echo "мало свободной памяти ($A МБ) — замер остановлен"; break; }
  # shellcheck disable=SC2086
  systemd-run --quiet --wait --pipe --collect -p User=fgs -p WorkingDirectory="$APP" -p MemoryMax=3000M -p MemorySwapMax=0 -p Nice=19 -p RuntimeMaxSec=150 \
    -E HOME=/opt/fgs/home -E PYTHONDONTWRITEBYTECODE=1 -E HF_HUB_OFFLINE=1 $ENVV "$PY" /tmp/mem_parts_en.py "$PART" 2>&1 | grep -E '^часть|МБ' || echo "часть $PART: не измерена"
done
rm -f /tmp/mem_parts_en.py
echo "после: доступно $(avail) МБ; сервис $(systemctl is-active fgs-backend)"
exit 0
