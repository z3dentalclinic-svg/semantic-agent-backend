"""
Sources World v0.1 — ОТДЕЛЬНЫЙ ЗАМЕР (Andrew 27.12.2026, 20:21): какие бесплатные адреса подсказок по странам реально отвечают.
Шаг probe: по одной-двум обычным фразам на адрес, до трёх попыток с разных прокси; печатается код ответа, число подсказок и первые три.
Рабочие парсеры, карта и сервис не меняются, платных вызовов нет.
"""
import argparse
import asyncio
import json
import os
import random
import re

import httpx

from parser.deep_prefix_en import ROOT, norm

UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36'
J = lambda r: json.loads(r.content.decode('utf-8', 'replace').lstrip('\ufeff'))


def second(r):
    d = J(r); return d[1] if isinstance(d, list) and len(d) > 1 and isinstance(d[1], list) else []


def deep(*names):
    """Все строки, лежащие в ответе под указанными именами полей."""
    def f(r):
        out = []

        def go(x):
            if isinstance(x, dict):
                for k, v in x.items():
                    if k in names and isinstance(v, str):
                        out.append(v)
                    else:
                        go(v)
            elif isinstance(x, list):
                for v in x:
                    go(v)
        t = r.content.decode('utf-8', 'replace').strip()
        m = re.search(r'[\[{].*[\]}]', t, re.S)
        go(json.loads(m.group(0))); return out
    return f


def sogou(r):
    t = r.content.decode('gb18030' if b'\\u' not in r.content and 'gb' in r.headers.get('content-type', '').lower() else 'utf-8', 'replace')
    m = re.search(r'\[.*\]', t, re.S); d = json.loads(m.group(0)); return d[1]


def naver(r):
    return [x[0] for g in J(r).get('items', []) for x in g if x]


def plist(r):
    t = r.content.decode('utf-8', 'replace')
    if t.lstrip().startswith('{') or t.lstrip().startswith('['):
        return deep('term')(r)
    return re.findall(r'<key>term</key>\s*<string>(.*?)</string>', t)


MID = {'US': ('com', 'ATVPDKIKX0DER'), 'CA': ('com', 'A2EUQ1WTGCTBG2'), 'MX': ('com', 'A1AM78C64UM0Y8'), 'BR': ('com', 'A2Q3Y263D00KWC'),
       'GB': ('co.uk', 'A1F83G8C2ARO7P'), 'DE': ('co.uk', 'A1PA6795UKMFR9'), 'FR': ('co.uk', 'A13V1IB3VIYZZH'), 'IT': ('co.uk', 'APJ6JRA9NG5V4'),
       'ES': ('co.uk', 'A1RKKUPIHCS9HS'), 'NL': ('co.uk', 'A1805IZSGTT6HS'), 'SE': ('co.uk', 'A2NODRKZP88ZB9'), 'PL': ('co.uk', 'A1C3SOZRARQ6R3'),
       'TR': ('co.uk', 'A33AVAJ2PDY3EV'), 'AE': ('co.uk', 'A2VIGQ35RCS4UG'), 'SA': ('co.uk', 'A17E79C6D8DWNP'), 'EG': ('co.uk', 'ARBP9OOSHTCHU'),
       'IN': ('co.uk', 'A21TJRUUN4KGV'), 'JP': ('co.jp', 'A1VC38T7YXB528'), 'AU': ('co.jp', 'A39IBJ37TRP1C6'), 'SG': ('co.jp', 'A19VAU5U5O7RUS')}
EBAY = {'US': 0, 'CA': 2, 'GB': 3, 'AU': 15, 'AT': 16, 'FR': 71, 'DE': 77, 'IT': 101, 'NL': 146, 'ES': 186, 'CH': 193, 'IE': 205, 'PL': 212}
APPLE = {'US': 143441, 'FR': 143442, 'DE': 143443, 'GB': 143444, 'IT': 143450, 'ES': 143454, 'JP': 143462, 'KR': 143466, 'IN': 143467, 'MX': 143468,
         'RU': 143469, 'PL': 143478, 'TR': 143480, 'BR': 143503, 'UA': 143492}


def req(src, q, cc, lang):
    """Источник → (адрес, параметры, заголовки, разбор)."""
    L, C = lang.lower(), cc.upper()
    h = {}
    if src == 'google':
        return 'https://suggestqueries.google.com/complete/search', {'client': 'firefox', 'hl': L, 'gl': C, 'q': q}, h, second
    if src == 'youtube':
        return 'https://suggestqueries.google.com/complete/search', {'client': 'firefox', 'ds': 'yt', 'hl': L, 'gl': C, 'q': q}, h, second
    if src == 'bing':
        return 'https://api.bing.com/osjson.aspx', {'query': q, 'mkt': f'{L}-{C}', 'cc': C}, h, second
    if src == 'yandex':
        dom = {'RU': 'ru', 'TR': 'com.tr', 'KZ': 'kz', 'BY': 'by', 'UZ': 'uz'}.get(C, 'com')
        return f'https://suggest.yandex.{dom}/suggest-ff.cgi', {'part': q, 'uil': L}, h, second
    if src == 'amazon':
        d, m = MID[C]
        return f'https://completion.amazon.{d}/api/2017/suggestions', {'mid': m, 'alias': 'aps', 'prefix': q, 'limit': '11'}, h, deep('value')
    if src == 'ebay':
        return 'https://autosug.ebay.com/autosug', {'kwd': q, 'sId': EBAY[C], '_ch': 0, 'fmt': 'osr'}, h, second
    if src == 'apple':
        h = {'X-Apple-Store-Front': f'{APPLE[C]},29', 'User-Agent': 'AppStore/3.0 iOS/17.0 model/iPhone15,2'}
        return 'https://search.itunes.apple.com/WebObjects/MZSearchHints.woa/wa/hints', {'clientApplication': 'Software', 'term': q}, h, plist
    if src == 'play':
        return 'https://market.android.com/suggest/SuggRequest', {'json': 1, 'c': 3, 'query': q, 'hl': L, 'gl': C}, h, deep('s')
    if src == 'mercadolibre':
        site = {'AR': 'MLA', 'BR': 'MLB', 'MX': 'MLM', 'CL': 'MLC', 'CO': 'MCO', 'PE': 'MPE', 'UY': 'MLU', 'VE': 'MLV', 'EC': 'MEC'}[C]
        return f'https://http2.mlstatic.com/resources/sites/{site}/autosuggest', {'showFilters': 'true', 'limit': 10, 'api_version': 2, 'q': q}, h, deep('q')
    T = {
        'seznam': ('https://suggest.seznam.cz/fulltext_ff', {'phrase': q}, second),
        'seznam_sk': ('https://suggest.seznam.sk/fulltext_ff', {'phrase': q}, second),
        'naver': ('https://ac.search.naver.com/nx/ac', {'q': q, 'con': 1, 'frm': 'nv', 'ans': 2, 'r_format': 'json', 'r_enc': 'UTF-8', 'r_unicode': 0, 't_koreng': 1, 'run': 2, 'rev': 4, 'q_enc': 'UTF-8', 'st': 100}, naver),
        'daum': ('https://suggest.search.daum.net/sushi/opensearch/pc', {'q': q}, second),
        'baidu': ('https://www.baidu.com/sugrec', {'prod': 'pc', 'wd': q}, deep('q')),
        'baidu_su': ('https://suggestion.baidu.com/su', {'wd': q, 'action': 'opensearch', 'ie': 'utf-8'}, second),
        'sogou': ('https://www.sogou.com/suggnew/ajajjson', {'key': q, 'type': 'web'}, sogou),
        'so360': ('https://sug.so.360.cn/suggest', {'word': q, 'encodein': 'utf-8', 'encodeout': 'utf-8', 'format': 'json'}, deep('word')),
        'shenma': ('https://sugs.m.sm.cn/web', {'q': q}, deep('w')),
        'bilibili': ('https://s.search.bilibili.com/main/suggest', {'term': q}, deep('value')),
        'taobao': ('https://suggest.taobao.com/sug', {'code': 'utf-8', 'q': q}, lambda r: [x[0] for x in J(r).get('result', [])]),
        'coccoc': ('https://coccoc.com/composer/autocomplete', {'q': q}, second),
        'startpage': ('https://www.startpage.com/suggestions', {'q': q, 'format': 'opensearch', 'segment': 'startpage.defaultffx', 'lui': 'english'}, second),
        'swisscows': ('https://api.swisscows.com/suggest', {'query': q, 'itemsCount': 10}, lambda r: [x for x in J(r) if isinstance(x, str)]),
        'yep': ('https://api.yep.com/ac/', {'query': q}, second),
        'kagi': ('https://kagi.com/api/autosuggest', {'q': q}, second),
        'mwmbl': ('https://mwmbl.org/api/v1/search/complete', {'q': q}, second),
        'mojeek': ('https://www.mojeek.co.uk/suggest', {'q': q}, second),
        'aol': ('https://search.aol.com/sugg/gossip/gossip-us-ura/', {'command': q, 'output': 'fxjson', 'nresults': 20}, second),
        'yahoo': ('https://search.yahoo.com/sugg/gossip/gossip-us-ura/', {'command': q, 'output': 'fxjson', 'nresults': 20}, second),
        'yahoo_ff': ('https://ff.search.yahoo.com/gossip', {'command': q, 'output': 'fxjson'}, second),
        'govuk': ('https://www.gov.uk/api/search/autocomplete.json', {'q': q}, lambda r: J(r).get('suggestions', [])),
        'etsy': ('https://www.etsy.com/suggestions_ajax.php', {'search_query': q, 'search_type': 'all'}, deep('query')),
        'walmart': ('https://www.walmart.com/typeahead/v3/complete', {'term': q, 'cat': 0}, deep('displayName')),
        'indeed': ('https://autocomplete.indeed.com/api/v0/suggestions/what', {'country': C, 'language': L, 'count': 10, 'query': q}, deep('suggestion')),
        'wb': ('https://suggestions.wildberries.ru/suggests/api/v7/hint', {'query': q, 'gender': 'common', 'locale': 'ru', 'lang': 'ru', 'appType': 1}, deep('name')),
        'wb_old': ('https://search.wb.ru/suggests/api/v5/hint', {'query': q, 'lang': 'ru', 'locale': 'ru', 'gender': 'common', 'appType': 1}, deep('name')),
        'rozetka': ('https://search.rozetka.com.ua/ua/search/api/v6/autocomplete/', {'country': 'UA', 'lang': 'ua', 'text': q}, deep('text', 'title')),
        'olx': (f"https://www.olx.{ {'UA': 'ua', 'PL': 'pl', 'PT': 'pt', 'RO': 'ro', 'BG': 'bg', 'KZ': 'kz'}.get(C, 'pl')}/api/v1/search/suggestions/", {'query': q}, deep('query', 'value', 'text')),
        'bol': (f'https://zoeksuggesties.s-bol.com/extern/qs/OpenSearchJSON/media_all/{q}', {}, second),
        'pinterest': ('https://www.pinterest.com/resource/AdvancedTypeaheadResource/get/', {'data': json.dumps({'options': {'term': q, 'pin_scope': 'pins', 'count': 10}})}, deep('query')),
        'reddit': ('https://www.reddit.com/api/search_typeahead.json', {'query': q}, deep('query', 'text')),
        'yelp': ('https://www.yelp.co.uk/search_suggest/v2/prefetch', {'loc': 'London', 'prefix': q}, deep('query', 'title')),
        'ozon': ('https://www.ozon.ru/api/composer-api.bx/_action/searchSuggestions', {'text': q}, deep('text', 'title')),
        'trendyol': ('https://public.trendyol.com/discovery-web-suggestionsearch-santral/api/v2/suggestions', {'text': q, 'culture': 'tr-TR'}, deep('text')),
        'tokopedia': ('https://ace.tokopedia.com/universe/v9', {'q': q, 'count': 10}, deep('title', 'keyword')),
        'flipkart': ('https://www.flipkart.com/api/4/discover/autosuggest', {'q': q}, deep('text', 'title')),
        'allegro': ('https://edge.allegro.pl/suggest', {'phrase': q}, deep('phrase', 'text')),
        'kleinanzeigen': ('https://www.kleinanzeigen.de/s-suchanfragen-vorschlaege.json', {'q': q}, deep('query', 'text')),
        'marktplaats': ('https://www.marktplaats.nl/lrp/api/suggestions', {'query': q}, deep('query', 'keyword', 'text')),
        'goo': ('https://search.goo.ne.jp/suggest/suggest.jsp', {'MT': q, 'IE': 'UTF-8'}, second),
        'rakuten': ('https://rdc-api-catalog-gateway-api.rakuten.co.jp/gsp/suggest', {'q': q}, deep('keyword', 'text')),
    }
    u, p, f = T[src]
    return u, p, h, f


async def one(c, src, q, cc, lang):
    u, p, h, f = req(src, q, cc, lang)
    r = await c.get(u, params=p or None, headers=h)
    if r.status_code == 204:
        return 204, [], ''
    if r.status_code != 200:
        return r.status_code, None, ''
    try:
        return 200, [norm(str(x)) for x in f(r)], ''
    except Exception as e:                                    # noqa: BLE001
        return 200, None, f"{type(e).__name__}; тип {r.headers.get('content-type', '?')[:30]}; длина {len(r.content)}; начало {r.content[:90]!r}"


def client(p, lang):
    return httpx.AsyncClient(proxy=p, timeout=12, headers={'User-Agent': UA, 'Accept-Language': f'{lang},en;q=0.7'}, follow_redirects=True)


def pool():
    try:
        from utils.proxy_pool import ProxyPool
    except ImportError:
        from proxy_pool import ProxyPool
    return list(dict.fromkeys(ProxyPool.get_all_proxies()))


async def probe(job):
    ps, rnd, lock = pool(), random.Random(7), asyncio.Semaphore(6)
    print(f"прокси {len(ps)}, адресов к проверке {len(job['probe'])}", flush=True)

    async def go(src, cc, lang, q):
        async with lock:
            best = None
            for p in rnd.sample(ps, 3):
                try:
                    async with client(p, lang) as c:
                        st, xs, why = await one(c, src, q, cc, lang)
                except Exception as e:                        # noqa: BLE001
                    st, xs, why = type(e).__name__, None, ''
                if best is None or xs:
                    best = (st, xs, why)
                if xs:
                    break
                await asyncio.sleep(1.5)
            st, xs, why = best
            return f"{src:14} {cc} [{q}] ответ {st}; " + (f"подсказок {len(xs)}: {' | '.join(xs[:3])}" if xs is not None else f'не разобран {why}')
    for t in await asyncio.gather(*(go(*x) for x in job['probe'])):
        print(t, flush=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--step', default='probe')
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'sources_world_job.json'), encoding='utf-8'))
    asyncio.run(probe(job))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
