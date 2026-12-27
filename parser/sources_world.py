"""
Sources World v0.3 — ОТДЕЛЬНЫЙ ЗАМЕР (Andrew 27.12.2026, 20:21): какие бесплатные адреса подсказок по странам реально отвечают.
Шаг probe: по одной-двум обычным фразам на адрес, до трёх попыток с разных прокси; печатается код ответа, число подсказок и первые три.
Рабочие парсеры, карта и сервис не меняются, платных вызовов нет.
"""
import argparse
import asyncio
import json
import os
import random
import re
import collections
import html
import time
import unicodedata

import httpx

from parser.deep_prefix_en import ROOT
from parser.planner_deep_en import export, unbox

UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36'
norm = lambda t: ' '.join(re.sub(r'<[^>]+>', '', html.unescape(unicodedata.normalize('NFKC', str(t)))).lower().split())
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
       'IE': ('co.uk', 'A28R8C7NBKEWEA'), 'BE': ('co.uk', 'AMEN7PMS3EDWL'), 'IN': ('co.uk', 'A21TJRUUN4KGV'), 'JP': ('co.jp', 'A1VC38T7YXB528'), 'AU': ('co.jp', 'A39IBJ37TRP1C6'), 'SG': ('co.jp', 'A19VAU5U5O7RUS')}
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
        'brave': ('https://search.brave.com/api/suggest', {'q': q}, second),
        'privacywall': ('https://www.privacywall.org/search/secure/suggestions.php', {'q': q, 'cc': C}, second),
        'yellowpages': ('https://www.yellowpages.com/autosuggest/headings.html', {'text': q}, lambda r: re.findall(r'<li[^>]*>(.*?)</li>', r.text, re.S) or deep('name', 'text', 'value')(r)),
        'pubmed': ('https://pubmed.ncbi.nlm.nih.gov/suggestions/', {'term': q}, lambda r: J(r).get('suggestions', [])),
        'mailru': ('https://suggests.go.mail.ru/sg_u', {'q': q}, deep('text')),
        'sogou_qq': ('https://sor.html5.qq.com/api/getsug', {'m': 'searxng', 'key': q}, sogou),
        'zhihu': ('https://www.zhihu.com/api/v4/search/suggest', {'q': q}, deep('query')),
        'yahoo_tw': ('https://tw.search.yahoo.com/sugg/gossip/gossip-tw-ura/', {'output': 'fxjson', 'command': q}, second),
        'nicovideo': (f'https://sug.search.nicovideo.jp/suggestion/expand/{q}', {}, lambda r: J(r).get('candidates', [])),
        'indeed_f': ('https://autocomplete.indeed.com/api/v0/suggestions/what', {'country': C, 'language': L, 'count': 10, 'formatted': 1, 'query': q}, deep('suggestion')),
        'olx_top': ({'PL': 'https://www.olx.pl/popularne/', 'UA': 'https://www.olx.ua/uk/popular/', 'KZ': 'https://www.olx.kz/popular/', 'UZ': 'https://www.olx.uz/popular/'}.get(C, 'https://www.olx.pl/popularne/'), {}, lambda r: re.findall(r'<a[^>]+href="[^"]*/q-[^"]+"[^>]*>(.*?)</a>', r.text, re.S)),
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


async def ask(src, items, ps, pause, st):
    """Один источник: очередь (страна, язык, фраза), на адрес один запрос в pause секунд; стоп, если отвечает меньше половины."""
    out, todo = {}, list(dict.fromkeys(items)); random.Random(3).shuffle(todo); n = collections.Counter(); t0 = time.time()

    async def worker(p, k):
        await asyncio.sleep(k * pause / max(len(ps), 1))
        async with client(p, 'en') as c:
            while todo and not (sum(n.values()) >= 60 and n['ok'] < 0.5 * sum(n.values())):
                cc, lang, q = todo.pop()
                try:
                    code, xs, _ = await one(c, src, q, cc, lang)
                    if xs is None:
                        n[f'код {code}'] += 1
                    else:
                        out[cc, q] = xs; n['ok'] += 1
                except Exception as e:                        # noqa: BLE001
                    n[type(e).__name__] += 1
                await asyncio.sleep(pause)
    await asyncio.gather(*(worker(p, k) for k, p in enumerate(ps)))
    st[src] = dict(n); print(f"  {src}: {dict(n)}; осталось {len(todo)}; {time.time() - t0:.0f} с", flush=True)
    return out


async def gb(job, box, ps):
    """Знают ли источники пропуски Semrush по solicitors london: ключ без последней буквы, контроль — случайные слова."""
    st, rnd = {}, random.Random(6)
    wd = [w for ks in box.values() for k in ks for w in norm(k).split() if w not in ('solicitors', 'solicitor', 'london', 'in')]
    box = dict(box); box['контроль: случайные слова'] = [f"{rnd.choice(wd)} {rnd.choice(wd)} solicitors london" for _ in range(300)]
    grp = {g: rnd.sample(sorted({norm(k) for k in box[g] if ' ' in norm(k)}), min(job['sample'], len({norm(k) for k in box[g] if ' ' in norm(k)}))) for g in job['groups']}
    abc = 'abcdefghijklmnopqrstuvwxyz0123456789'
    poll = [f for s in ('solicitors london', 'solicitor london') for x in abc for f in (f'{s} {x}', f'{x} {s}')] + ['solicitors london', 'solicitors london ', 'solicitor london', 'solicitor london ']
    qs = [('GB', 'en', q) for q in sorted({k[:-1] for ks in grp.values() for k in ks} | set(poll))]
    names = list(job['gb'])
    outs = dict(zip(names, await asyncio.gather(*(ask(e, qs, ps, job['gb'][e], st) for e in names)))); res = {}
    for e in names:
        o = {q: v for (_, q), v in outs[e].items()}
        print(f"{e}: " + '; '.join(f"{g} {sum(k in o.get(k[:-1], []) for k in ks)} из {sum(k[:-1] in o for k in ks)}" for g, ks in grp.items()), flush=True)
        f = {x for q in poll for x in o.get(q, []) if 'solicitor' in x and 'london' in x}
        print(f"   опрос по буквам: запросов {sum(q in o for q in poll)}, ключей с обоими словами {len(f)}", flush=True)
        res[e] = {'know': {g: [k for k in ks if k in o.get(k[:-1], [])] for g, ks in grp.items()}, 'poll': sorted(f)}
    export('sources-gb-' + job['tag'], res)


LAT = 'abcdefghijklmnopqrstuvwxyz'
CYR = 'абвгдежзийклмнопрстуфхцчшщэюя'
ABC = {'ru': CYR, 'uk': 'абвгґдеєжзиіїйклмнопрстуфхцчшщюя', 'bg': 'абвгдежзийклмнопрстуфхцчшщюя', 'el': 'αβγδεζηθικλμνξοπρστυφχψω', 'ar': 'ابتثجحخدذرزسشصضطظعغفقكلمنهوي',
       'he': 'אבגדהוזחטיכלמנסעפצקרשת', 'ja': 'あいうえおかきくけこさしすせそたちつてとなにぬねのはひふへほまみむめもやゆよらりるれろわ',
       'ko': '가나다라마바사아자차카타파하', 'th': 'กขคงจฉชซดตถทธนบปผฝพฟภมยรลวศสหอ'}


def bare(t):
    return ''.join(c for c in unicodedata.normalize('NFKD', norm(t)) if not unicodedata.combining(c))


def topic(seed):
    """Фраза по теме: в ней есть основа каждого слова сида (окончания и диакритика не важны, слитное письмо тоже)."""
    parts = [w if len(w) < 6 else w[:-2] for w in bare(seed).split()]
    return lambda k: all(w in bare(k) for w in parts)


async def world(job, ps, app):
    st, rnd, P = {}, random.Random(5), job['pause']
    pz = lambda e: P.get(e, P['default'])
    plan = collections.defaultdict(list)
    for cc, lang, kind, seed, src in job['world']:
        qs = [seed, seed + ' '] + [f'{seed} {x}' for x in ABC.get(lang, LAT)]
        for e in src:
            plan[e] += [(cc, lang, q) for q in qs]
    print('опрос: ' + ', '.join(f'{e} {len(v)}' for e, v in plan.items()), flush=True)
    names = list(plan); polled = dict(zip(names, await asyncio.gather(*(ask(e, plan[e], ps, pz(e), st) for e in names))))
    got, extra = {}, {}
    for cc, lang, kind, seed, src in job['world']:
        ok = topic(seed); qs = [seed, seed + ' '] + [f'{seed} {x}' for x in ABC.get(lang, LAT)]
        for e in src:
            o = polled[e]; got[cc, kind, e] = {x for q in qs for x in o.get((cc, q), []) if ok(x) and bare(x) != bare(seed)}
            extra[cc, kind, e] = sum((cc, q) in o for q in qs)
    # проверка новых: отдаёт ли их Google по самому ключу без последней буквы; для сравнения — собственные ключи Google
    ver, echo, checks = collections.defaultdict(list), collections.defaultdict(list), {}
    for cc, lang, kind, seed, src in job['world']:
        base = {bare(x) for x in got[cc, kind, 'google']}
        tails = sorted({w for x in got[cc, kind, 'google'] | got[cc, kind, 'bing'] for w in norm(x).split() if bare(w) not in {bare(y) for y in seed.split()} and len(w) > 2})
        fake = sorted({f'{seed} {rnd.choice(tails)} {rnd.choice(tails)}' for _ in range(job['echo'] * 2)})[:job['echo']] if len(tails) > 3 else []
        for e in src:
            ks = sorted(got[cc, kind, e] if e == 'google' else {x for x in got[cc, kind, e] if bare(x) not in base})
            pick = rnd.sample(ks, min(job['check'], len(ks))); checks[cc, kind, e] = (ks, pick, fake)
            ver['google'] += [(cc, lang, k[:-1]) for k in pick]
            echo[e] += [(cc, lang, k[:-1]) for k in fake]
    q2 = {e: list(echo[e]) + (list(ver['google']) if e == 'google' else []) for e in names}
    print('проверка: ' + ', '.join(f'{e} {len(v)}' for e, v in q2.items()), flush=True)
    second_ = dict(zip(names, await asyncio.gather(*(ask(e, q2[e], ps, pz(e), {}) for e in names))))
    vol = await volumes(job, app, {cc: sorted({k for (c, _, _), (ks, _, _) in checks.items() if c == cc for k in ks}) for cc in job['geo']})
    rows = []
    for cc, lang, kind, seed, src in job['world']:
        for e in src:
            ks, pick, fake = checks[cc, kind, e]; g, o = second_['google'], second_[e]
            seen = [k for k in pick if (cc, k[:-1]) in g]; miss = [k for k in seen if bare(k) not in {bare(x) for x in g[cc, k[:-1]]}]
            fk = [k for k in fake if (cc, k[:-1]) in o]; ec = [k for k in fk if bare(k) in {bare(x) for x in o[cc, k[:-1]]}]
            v = vol.get(cc); vv = [v[k] for k in ks if v and k in v]
            rows.append([cc, kind, e, extra[cc, kind, e], len(got[cc, kind, e]), len(ks), len(seen), len(miss), len(fk), len(ec), len(vv), sum(x[1] > 0 or x[0] > 0 for x in vv), sum(x[0] > 0 for x in vv)])
            print('СТР ' + ' '.join(map(str, rows[-1])), flush=True)
    export('sources-world-' + job['tag'], {'rows': rows, 'got': {'|'.join(k): sorted(v) for k, v in got.items()}, 'new': {'|'.join(k): v[0] for k, v in checks.items()}, 'vol': vol, 'st': st})


async def volumes(job, app, keys):
    """Частота новых ключей у самого Google по стране, 2023-01 … 2026-11; планировщик бесплатный, один запрос на страну."""
    import importlib.util
    import sys
    f = os.path.join(app, 'utils', 'keyword_planner.py')
    if not app or not os.path.isfile(f):
        print('планировщик не найден, частоты нет'); return {}
    sp = importlib.util.spec_from_file_location('kp_service', f); mod = importlib.util.module_from_spec(sp); sys.modules['kp_service'] = mod; sp.loader.exec_module(mod)
    fit = lambda k: len(k) <= 80 and len(k.split()) <= 10 and not re.search(r"[!@%,*()={}~`<>?|;\\\"^\[\]]", k)
    out = {}
    async with httpx.AsyncClient(timeout=120) as c:
        for cc, ks in keys.items():
            ks = [k for k in ks if fit(k)][:9000]
            if not ks:
                continue
            body = {'keywords': ks, 'keywordPlanNetwork': 'GOOGLE_SEARCH', 'geoTargetConstants': [f"geoTargetConstants/{job['geo'][cc]}"], 'historicalMetricsOptions': {'yearMonthRange': job['years']}}
            try:
                d = await mod._post(c, "customers/%s:generateKeywordHistoricalMetrics" % mod._customer_id(), body)
            except Exception as e:                            # noqa: BLE001
                print(f"  частота {cc}: ошибка {type(e).__name__} {re.sub(r'[0-9]{6,}', '#', str(e))[:160]}", flush=True); continue
            r = {}
            for it in d.get('results') or []:
                m = it.get('keywordMetrics') or {}; v = mod._metric_row(m).get('volume') or 0
                pk = max([int(x.get('monthlySearches') or 0) for x in m.get('monthlySearchVolumes') or []] or [0])
                for t in [it.get('text') or ''] + list(it.get('closeVariants') or []):
                    r[norm(t)] = [v, pk]
            out[cc] = {k: r.get(k, [0, 0]) for k in ks}
            await asyncio.sleep(1.2)
    print(f"частота: стран {len(out)}, ключей {sum(map(len, out.values()))}", flush=True)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument('--out-base', required=True); ap.add_argument('--app', default='')
    a = ap.parse_args(argv)
    job = json.load(open(os.path.join(ROOT, 'ops', 'sources_world_job.json'), encoding='utf-8'))
    if job.get('probe'):
        asyncio.run(probe(job))
    if job.get('gb'):
        asyncio.run(gb(job, unbox(os.path.join(a.out_base, 'planner_deep', 'inbox.pem'), os.path.join(ROOT, job['inbox'])), pool()))
    if job.get('world'):
        asyncio.run(world(job, pool(), a.app))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
