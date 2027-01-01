"""
Research New EN v0.1 — исследовательские прогоны EN-парсеров на новых сидах, сид за сидом, и сразу фильтры
(Andrew 31.12.2026, 22:28–22:55: «на текущих ресерч парсерах прогнать ещё 5–7 тестовых сидов… результаты обязательно прогнать
через фильтры»; «сделай скрипт, чтобы он показывал, на каком этапе парсинг, и после окончания сида… сразу результат отправлять
в фильтры»; платная часть фильтров разрешена заранее: «как только сид прошёл, сразу отправляй его в фильтры, не жди»).

Что делает. По каждому сиду по очереди запускает четыре исследовательских парсера рабочего сервиса — suffix, prefix, infix, missed —
их обычными очередями (/api/<парсер>-map-en/batch, один сид в очереди): полная карта, все агенты, тот же темп и те же правила
(проба пула, сбоев не больше 3 %), что у прежних 13 сидов. Отличается только регион: Великобритания, Лондон (решение Andrew).
Когда у сида готовы все четыре прогона, сид сразу уходит в цепочку фильтров (parser/chain_run_en.py — тот же набор слоёв, что
в контрольном прогоне 23.12: l25, l3, control, groups, tails, rescue, twins), а парсинг следующего сида идёт дальше.

Чего НЕ делает. Код парсеров, генераторов, фильтров и сервиса не меняет; сервис не перезапускает; файлы ops/chain_en_job.json и
ops/chain_en_seeds.json не трогает (задание и список прогонов для цепочки пишет в свою папку out/research-new).

Состояние — out/research-new/state.json (этап, сколько запросов записано из скольких, готовые сиды, фильтры); читать —
ops/research_new_en_status.sh. На экран и в журнал — только числа, метки ipNN, названия сидов и этапов; ключи не печатаются.

Метки чувствительных адресов (SLOW_IPS). 31.12.2026 в Webshare заменены прежние ip42 и ip43; из-за этого сдвинулись метки ещё
15 адресов (метка — место адреса в пуле). Список ниже — те же 23 чувствительных адреса под новыми метками плюс два новых адреса
(ip01, ip04), про которые ещё ничего не известно. Сверка — по отпечаткам ops/ip_marks_en.sh до и после замены.
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

# RESEARCH_NEW_EN_BUILD = 'research_new_en_0.1'
# RESEARCH_NEW_EN_BUILD = 'research_new_en_0.2'
# RESEARCH_NEW_EN_BUILD = 'research_new_en_0.3'
# RESEARCH_NEW_EN_BUILD = 'research_new_en_0.4'
# RESEARCH_NEW_EN_BUILD = 'research_new_en_0.5'
# RESEARCH_NEW_EN_BUILD = 'research_new_en_0.6'
RESEARCH_NEW_EN_BUILD = 'research_new_en_0.7'   # Andrew 01.01, 19:29–19:33: ещё три новых сида («лучшая пицца лондон, амортизатор на мазда 6», в 19:34 третий — «отбеливание зубов»),
                                                # порядок прежний; после фильтров сида сразу запрашивается частота планировщика Google (бесплатно)
# 0.6:                                          # Andrew 01.01, 05:19 «да пожалуй нужно»: один раз, сразу после тестового парсера очередного сида (пул свободен),
                                                # карта на 3000 запросов идёт вживую по трём прежним сидам (Ирландия / Дублин) и сверяется с базой архива
# 0.5:                                          # 01.01, 02:10: после большого прогона сервис держит 5,4 ГБ, свободно 2,1 ГБ — фильтры ждали память и не стартовали.
                                                # Теперь в расчёт берётся и своп (на сервере 4 ГБ, свободен): порог свободной памяти ниже, но вместе со свопом — не меньше 5 500 МБ
# 0.4:                                          # Andrew 31.12.2026, 23:56 «да давай так»: после каждого готового сида, пока пул свободен, этот сид проходит тестовый
                                                # парсер (parser/test_parser_en.py из ветки en-test-parsers); после фильтров — сверка найденного с годными ключами
# 0.3:                                          # адрес, который очередь перевела на медленный темп после 403, остаётся на нём и в следующих очередях
                                                # (у каждого парсера и сида очередь своя, сама она этого между очередями не помнит)
# 0.2:                                          # перезапуск скрипта не плодит повторных прогонов: идущая или уже готовая очередь этого же сида подхватывается;
                                                # фильтры стартуют при 3 000 МБ свободной памяти (было 5 000: столько после большого прогона не набирается)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# SEEDS = ('delivery service', 'workwear clothing', 'volkswagen passat battery', 'london to paris tickets', 'dental implants')
SEEDS = ('delivery service', 'workwear clothing', 'volkswagen passat battery', 'london to paris tickets', 'dental implants',
         # 'best pizza london', 'mazda 6 shock absorber', 'teeth whitening')
         # 'best pizza london', 'solar panel installation', 'teeth whitening')
         'best pizza london', 'solar panel installation', 'laser eye surgery')  # 19:59: третий — лазерная коррекция зрения вместо отбеливания зубов (медицина, но не стоматология); 0.7 (19:34: вместо налогового вычета — «отбеливание зубов»; 19:56: вместо амортизатора — солнечные панели, «коммерческий и технический»): первые пять готовы и пропускаются, состояние по ним сохраняется
APP_DIR = '/opt/fgs/app'                  # 0.7: код сервиса — только читается модулем планировщика
PARSERS = ('suffix', 'prefix', 'infix', 'missed')
COUNTRY, LANGUAGE, CITY = 'gb', 'en', 'London'
# прежние 23 метки: ip01 02 03 04 07 08 09 11 13 15 17 22 24 25 27 29 32 33 36 40 44 45 48 (до замены адресов 31.12.2026)
SLOW_IPS = ('ip01,ip02,ip03,ip04,ip07,ip08,ip09,ip11,ip13,ip15,ip17,ip19,ip22,ip25,ip27,ip28,ip29,ip30,ip33,ip35,ip36,'
            'ip42,ip44,ip45,ip48')
SUFFIX_PACE = {'pace_level': 2, 'accel': 0, 'fastest_level': 2}          # так шла очередь суффикса на прежних сидах (0,35–0,40 с)
API = 'http://127.0.0.1:8000'
POLL_SEC = 20
RUN_MAX_SEC = 3 * 3600                    # один парсер на одном сиде: прежние прогоны шли 3–47 минут
BUSY_WAIT_MAX_SEC = 40 * 60
TRIES = 2
RUNS_DIRS = {p: os.environ.get(f'{p.upper()}_EN_RUNS_DIR') or f'/var/data/{p}_en_runs' for p in PARSERS}

# CHAIN_JOB = {'tag': 'n1', 'paid': ['l25', 'l3', 'control', 'groups'], 'tails': True, 'rescue': True, 'twins': True,
# 01.01, 02:40: слой «контроль» (второе мнение по ВСЕМ ключам) на широком сиде delivery service оценён в $3,53 сверх $3,28 уже потраченных.
# Пока Andrew не решил, платить ли за него, цепочка идёт без «контроля» и «групп» (метка n0): L2.5 и L3 нужны в любом варианте, их ответы
# хранятся на сид (out/paid) и при добавлении «контроля» второй раз не оплачиваются.
CHAIN_JOB = {'tag': 'n0', 'paid': ['l25', 'l3'], 'tails': True, 'rescue': True, 'twins': True,
             # 'codes': False, 'budget_usd': 3.0, 'export': False}
             'codes': False, 'budget_usd': 6.0, 'export': False}          # 01.01, 02:25: на сиде delivery service (26 тыс. годных после L0–L2) оценка L3 — $3,73,
                                                                          # цепочка остановилась на потолке $3 после $0,38; оплаченные ответы берутся готовыми
# CHAIN_NEED_MB = 5000                    # как в ops/chain_en_run.sh: цепочке нужно до 4,6 ГБ (0.1)
# CHAIN_NEED_MB = 3000                    # 0.2: потолок памяти процесса тот же (4,7 ГБ на весь скрипт); при нехватке ядро гасит цепочку, а не сервис
CHAIN_NEED_MB = 1200                      # 0.5: свободной памяти без свопа
# CHAIN_NEED_WITH_SWAP_MB = 5500          # 0.5: свободной памяти вместе со свободным свопом
# CHAIN_NEED_WITH_SWAP_MB = 4200          # 01.01, 07:16: после прогона на 692 тыс. запросов сервис держит 5,1 ГБ и не отпускает; свободно 2,4 ГБ + своп 2,4 ГБ = 4,8 ГБ,
                                          # фильтры третьего сида ждали 40 минут. Цепочке хватало 3,1 ГБ на самом большом сиде
CHAIN_NEED_WITH_SWAP_MB = 3600            # 0.7: своп к вечеру занят больше (свободно 1,8 ГБ), после большого прогона сумма выходит около 4,2 ГБ
CHAIN_MAX_SEC = 60 * 60
CHAIN_MEM_WAIT_SEC = 90 * 60
# 0.4: тестовый парсер на готовом сиде — в паузе между сидами исследования (пул адресов один)
TEST_SRC = os.environ.get('EN_TEST_SRC') or '/opt/fgs/prefilter_en/src_test'      # отдельная папка кода ветки en-test-parsers
# TEST_COOL_SEC = 180                     # исследовательские парсеры идут мимо счётчика адресов: даём адресам остыть после прогона
TEST_COOL_SEC = 300                       # 01.01: в первом же прогоне один адрес получил 403 — пауза перед тестом длиннее (счёт адреса за 15 минут успевает упасть на треть)
TEST_MAX_SEC = 300
OLD_TEST = {'seeds': ('iphone repair', 'can you take ibuprofen', 'mobile tyre fitting near me'), 'country': 'ie', 'city': 'Dublin', 'pause': 10}   # 0.6
TEST_LIMIT = 3000

now = lambda: time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
slug_of = lambda seed: ''.join(ch if ch.isalnum() else '-' for ch in seed.lower())[:40]


def log(msg: str) -> None:
    print(f"{time.strftime('%d.%m %H:%M:%S', time.gmtime())} {msg}", flush=True)


def call(path: str, timeout: float = 40.0, **params):
    """→ (ответ сервиса или None, код HTTP или название ошибки). Ключ владельца берётся из окружения и никуда не печатается."""
    q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    req = urllib.request.Request(f'{API}{path}' + (f'?{q}' if q else ''),
                                 headers={'Authorization': 'Bearer ' + os.environ['ACCESS_OWNER_KEY'].strip(),
                                          'User-Agent': 'fgs-research-new'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read()), r.status
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read()), e.code
        except Exception:                                    # noqa: BLE001
            return None, e.code
    except Exception as e:                                   # noqa: BLE001
        return None, type(e).__name__


class State:
    """Состояние в файле: пишется целиком, через временный файл."""

    def __init__(self, out: str, seeds):
        self.path, self.lock = os.path.join(out, 'state.json'), threading.Lock()
        self.d = {'build': RESEARCH_NEW_EN_BUILD, 'started': now(), 'updated': now(), 'finished': None, 'region': [COUNTRY, CITY],
                  'seeds': list(seeds), 'now': None, 'runs': {s: {} for s in seeds}, 'seeds_done': [], 'chain': {},
                  'slow_ips': sorted(SLOW_IPS.split(',')), 'test': {}, 'compare': []}
        if os.path.isfile(self.path):                        # продолжение после остановки: готовые прогоны не повторяются
            try:
                old = json.load(open(self.path, encoding='utf-8'))
                for s in seeds:
                    self.d['runs'][s] = {p: r for p, r in (old.get('runs') or {}).get(s, {}).items() if r.get('ok')}
                self.d['chain'] = {s: c for s, c in (old.get('chain') or {}).items() if c.get('status') == 'done' and s in seeds}
                self.d['started'] = old.get('started') or self.d['started']
                self.d['slow_ips'] = sorted(set(self.d['slow_ips']) | set(old.get('slow_ips') or []))        # 0.3
                self.d['seeds_done'] = [s for s in (old.get('seeds_done') or []) if s in seeds]
                self.d['test'] = {s: c for s, c in (old.get('test') or {}).items() if c.get('status') == 'done' and s in seeds}      # 0.4
                self.d['compare'] = list(old.get('compare') or [])
                if (old.get('old_test') or {}).get('status') == 'done':                                                        # 0.6
                    self.d['old_test'] = old['old_test']
            except Exception as e:                           # noqa: BLE001
                log(f'прежнее состояние не прочитано ({type(e).__name__}) — начинаю заново')
        self.save()

    def save(self) -> None:
        with self.lock:
            self.d['updated'] = now()
            tmp = self.path + '.tmp'
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(self.d, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.path)


def any_busy() -> str:
    """Идёт ли сейчас очередь или прогон какого-нибудь EN-парсера (пул адресов один)."""
    for p in PARSERS:
        d, code = call(f'/api/{p}-map-en/batch/status')
        if d and (d.get('status') == 'running' or d.get('run')):
            return p
    return ''


def adopt(st: 'State', seed: str, parser: str) -> str:
    """→ batch_id очереди этого парсера, если она из одного этого сида, начата после старта исследования и идёт либо уже прошла; иначе ''."""
    v, _code = call(f'/api/{parser}-map-en/batch/status')
    items = (v or {}).get('items') or []
    if (v and len(items) == 1 and str(items[0].get('seed') or '').lower() == seed.lower() and str(v.get('started_at') or '') >= st.d['started']
            and (v.get('status') == 'running' or items[0].get('status') in ('done', 'done_analysis_error'))):
        return str(v.get('batch_id') or '')
    return ''


def run_numbers(parser: str, run_id: str) -> dict:
    try:
        m = json.load(open(os.path.join(RUNS_DIRS[parser], run_id, 'meta.json'), encoding='utf-8'))
        return {k: m.get(k) for k in ('status', 'total_queries', 'total_keywords', 'started_at', 'finished_at')}
    except Exception as e:                                   # noqa: BLE001
        return {'meta_error': type(e).__name__}


def run_parser(st: State, seed: str, parser: str) -> dict:
    """Одна очередь из одного сида → {'ok', 'run_id', числа}."""
    t0 = time.time()
    while True:                                              # пул один: ждём, пока не кончится чужой прогон
        b = any_busy()
        if not b or (b == parser and adopt(st, seed, parser)):
            break
        if time.time() - t0 > BUSY_WAIT_MAX_SEC:
            return {'ok': False, 'why': f'пул занят прогоном {b} дольше {BUSY_WAIT_MAX_SEC // 60} мин'}
        st.d['now'] = {'seed': seed, 'parser': parser, 'stage': f'жду: идёт прогон {b}', 'at': now()}
        st.save()
        time.sleep(30)
    bid = adopt(st, seed, parser)                            # 0.2: скрипт перезапускали — очередь этого сида уже идёт или готова
    if bid:
        log(f'{seed} / {parser}: подхвачена очередь {bid}')
    else:
        # params = {'seeds': seed, 'country': COUNTRY, 'language': LANGUAGE, 'city': CITY, 'slow_ips': SLOW_IPS}
        params = {'seeds': seed, 'country': COUNTRY, 'language': LANGUAGE, 'city': CITY, 'slow_ips': ','.join(st.d['slow_ips'])}      # 0.3
        if parser == 'suffix':
            params.update(SUFFIX_PACE)
        d, code = call(f'/api/{parser}-map-en/batch', timeout=90, **params)
        if not d or d.get('status') != 'running':
            return {'ok': False, 'why': f"очередь не запустилась: {code} {(d or {}).get('status')} {str((d or {}).get('note') or (d or {}).get('error') or '')[:80]}"}
        bid = d.get('batch_id')
        log(f"{seed} / {parser}: очередь {bid} запущена, пауза {d.get('pace')}, медленных адресов {len(d.get('ip_levels') or {})}")
    t0, misses, view = time.time(), 0, None
    while True:
        time.sleep(POLL_SEC)
        v, code = call(f'/api/{parser}-map-en/batch/status')
        if not v or v.get('batch_id') != bid:
            misses += 1
            if misses >= 15:                                 # пять минут сервис не отвечает или отдаёт чужую очередь
                return {'ok': False, 'why': f'потеряна очередь {bid}: {code}', 'batch_id': bid}
            continue
        misses, view = 0, v
        it = (v.get('items') or [{}])[0]
        run = v.get('run') or {}
        pr = run.get('progress') or {}
        st.d['now'] = {'seed': seed, 'parser': parser, 'batch_id': bid, 'batch_status': v.get('status'), 'item_status': it.get('status'),
                       'attempts': len(it.get('attempts') or []), 'run_id': run.get('run_id'), 'stage': pr.get('stage'),
                       'recorded': pr.get('recorded'), 'planned': pr.get('planned'), 'keywords': pr.get('keywords'),
                       'answers_429': pr.get('answers_429'), 'fails': pr.get('fails'), 'dead_ips': sorted((pr.get('dead_ips') or {}).keys()),
                       'stages_done': len(pr.get('stages_done') or []), 'run_elapsed_s': run.get('elapsed_s'),
                       'last_probe': v.get('last_probe'), 'at': now()}
        st.save()
        if v.get('status') != 'running':
            break
        if time.time() - t0 > RUN_MAX_SEC:
            call(f'/api/{parser}-map-en/batch/stop')
            return {'ok': False, 'why': f'дольше {RUN_MAX_SEC // 3600} ч — очередь остановлена после текущего прогона', 'batch_id': bid}
    slow = sorted(set(st.d['slow_ips']) | set((view.get('ip_levels') or {}).keys()))                # 0.3
    if slow != st.d['slow_ips']:
        log(f"{seed} / {parser}: на медленный темп переведены {sorted(set(slow) - set(st.d['slow_ips']))}; всего медленных {len(slow)}")
        st.d['slow_ips'] = slow
    it = (view.get('items') or [{}])[0]
    out = {'ok': it.get('status') in ('done', 'done_analysis_error') and bool(it.get('run_id')), 'batch_id': bid,
           'batch_status': view.get('status'), 'item_status': it.get('status'), 'run_id': it.get('run_id'),
           'attempts': [{k: a.get(k) for k in ('pace', 'result', 'fail_pct', 'total_queries', 'keys', 'minutes', 'dead_ips', 'new_slow_ips', 'error')}
                        for a in (it.get('attempts') or [])],
           'minutes': round((time.time() - t0) / 60, 1), 'slow_ips_after': sorted((view.get('ip_levels') or {}).keys())}
    if out['run_id']:
        out.update(run_numbers(parser, out['run_id']))
    if not out['ok']:
        out['why'] = f"очередь кончилась: {view.get('status')}, сид: {it.get('status')}, {str(view.get('error') or '')[:120]}"
    return out


# ── фильтры: сид со всеми четырьмя прогонами → цепочка ─────────────────────────────────────────────────────────────────
def free_mb() -> int:
    try:
        for line in open('/proc/meminfo'):
            if line.startswith('MemAvailable'):
                return int(line.split()[1]) // 1024
    except Exception:                                        # noqa: BLE001
        pass
    return 0


def swap_free_mb() -> int:                                   # 0.5
    try:
        for line in open('/proc/meminfo'):
            if line.startswith('SwapFree'):
                return int(line.split()[1]) // 1024
    except Exception:                                        # noqa: BLE001
        pass
    return 0


def chain_seed(st: State, out: str, out_base: str, seed: str) -> None:
    slug, c = slug_of(seed), st.d['chain'].setdefault(seed, {})
    runs = [f"{p}={st.d['runs'][seed][p]['run_id']}" for p in PARSERS if st.d['runs'][seed].get(p, {}).get('ok')]
    job_path, seeds_path, log_path = (os.path.join(out, f'{n}-{slug}') for n in ('job.json', 'seeds.json', 'chain.log'))
    json.dump(dict(CHAIN_JOB, seeds=[seed]), open(job_path, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    json.dump({'note': 'новые сиды 31.12.2026, регион gb / London', 'seeds': {seed: runs}}, open(seeds_path, 'w', encoding='utf-8'),
              ensure_ascii=False, indent=1)
    c.update(status='жду память', queued=now(), runs=len(runs), log=os.path.basename(log_path))
    st.save()
    t0 = time.time()
    # while free_mb() < CHAIN_NEED_MB:
    while free_mb() < CHAIN_NEED_MB or free_mb() + swap_free_mb() < CHAIN_NEED_WITH_SWAP_MB:       # 0.5
        if time.time() - t0 > CHAIN_MEM_WAIT_SEC:
            c.update(status='не запущена: мало памяти', free_mb=free_mb())
            st.save()
            log(f'{seed} / фильтры: свободной памяти {free_mb()} МБ, свопа {swap_free_mb()} МБ, нужно {CHAIN_NEED_MB} и {CHAIN_NEED_WITH_SWAP_MB} вместе — не запущены')
            return
        time.sleep(60)
    c.update(status='идут', started=now(), free_mb=free_mb())
    st.save()
    log(f'{seed} / фильтры: запуск, прогонов {len(runs)}, свободной памяти {c["free_mb"]} МБ, свопа {swap_free_mb()} МБ')
    try:
        with open(log_path, 'a', encoding='utf-8') as f:
            f.write(f'=== {now()} {RESEARCH_NEW_EN_BUILD}\n')
            f.flush()
            r = subprocess.run([sys.executable, '-m', 'parser.chain_run_en', '--job', job_path, '--seeds-file', seeds_path,
                                '--out-base', out_base], cwd=ROOT, stdout=f, stderr=subprocess.STDOUT, timeout=CHAIN_MAX_SEC,
                               preexec_fn=lambda: os.nice(10))
        rc = r.returncode
    except subprocess.TimeoutExpired:
        rc = 'дольше часа'
    except Exception as e:                                   # noqa: BLE001
        rc = type(e).__name__
    spent = ''
    try:
        for line in open(log_path, encoding='utf-8', errors='replace'):
            if line.startswith('РАСХОД:'):
                spent = line.strip()[:160]
    except Exception:                                        # noqa: BLE001
        pass
    done = rc == 0 and os.path.isfile(os.path.join(out_base, f"{CHAIN_JOB['tag']}-{slug}", 'result.jsonl.gz'))
    c.update(status='done' if done else f'ошибка: код {rc}', finished=now(), spent=spent)
    st.save()
    log(f"{seed} / фильтры: {'готово' if done else 'ОШИБКА, код ' + str(rc)}; {spent}")
    if done:                                                 # 0.7: частота планировщика Google по годным ключам сида — для сверки по ключам с частотой
        try:
            r = subprocess.run([sys.executable, '-m', 'parser.volume_new_en', '--out-base', out_base, '--app', APP_DIR, '--seeds', seed],
                               cwd=ROOT, capture_output=True, text=True, timeout=600, preexec_fn=lambda: os.nice(10))
            last = [x.strip()[:220] for x in (r.stdout or '').splitlines() if x.startswith('ИТОГ')]
            log(f"{seed} / частота Google: {last[-1] if last else 'итога нет, код ' + str(r.returncode)}")
        except Exception as e:                               # noqa: BLE001
            log(f'{seed} / частота Google: ошибка {type(e).__name__}')


# ── 0.4: тестовый парсер на готовом сиде и сверка ─────────────────────────────────────────────────────────────────────
def test_seed(st: State, out: str, out_base: str, seed: str) -> None:
    """Пул свободен (исследование этого сида кончилось, следующего ещё не началось) → тестовый парсер на этом сиде, лимит 3 000."""
    import glob
    slug, c = slug_of(seed), st.d['test'].setdefault(seed, {})
    if not os.path.isfile(os.path.join(TEST_SRC, 'parser', 'test_parser_en.py')):
        c.update(status='нет кода тестового парсера')
        st.save()
        log(f'{seed} / тестовый парсер: нет кода в {os.path.basename(TEST_SRC)} — пропущен')
        return
    c.update(status='пауза перед тестом', at=now())
    st.d['now'] = {'seed': seed, 'parser': 'тестовый парсер', 'stage': f'пауза {TEST_COOL_SEC} с перед запуском', 'at': now()}
    st.save()
    time.sleep(TEST_COOL_SEC)
    b = any_busy()
    if b:
        c.update(status=f'не запущен: идёт прогон {b}')
        st.save()
        log(f'{seed} / тестовый парсер: пул занят прогоном {b} — пропущен')
        return
    c.update(status='идёт', started=now())
    st.d['now'] = {'seed': seed, 'parser': 'тестовый парсер', 'stage': 'идёт', 'at': now()}
    st.save()
    log_path = os.path.join(out, f'test.log-{slug}')
    try:
        with open(log_path, 'a', encoding='utf-8') as f:
            f.write(f'=== {now()} {RESEARCH_NEW_EN_BUILD}\n')
            f.flush()
            r = subprocess.run([sys.executable, '-m', 'parser.test_parser_en', '--out-base', out_base, '--seeds', seed, '--country', COUNTRY,
                                '--language', LANGUAGE, '--city', CITY, '--limit', str(TEST_LIMIT)], cwd=TEST_SRC, stdout=f,
                               stderr=subprocess.STDOUT, timeout=TEST_MAX_SEC)
        rc = r.returncode
    except subprocess.TimeoutExpired:
        rc = f'дольше {TEST_MAX_SEC} с'
    except Exception as e:                                   # noqa: BLE001
        rc = type(e).__name__
    summ = sorted(glob.glob(os.path.join(out_base, 'test-parser', f'*-{slug}', 'summary.json')))
    s = {}
    if rc == 0 and summ:
        try:
            s = json.load(open(summ[-1], encoding='utf-8'))
        except Exception:                                    # noqa: BLE001
            s = {}
    if s and str(s.get('at') or '') >= c['started']:
        c.update(status='done', finished=now(), **{k: s.get(k) for k in ('seconds', 'probe_s', 'build_s', 'sent_by_queue', 'sent_total', 'retried', 'lost',
                                                                           'statuses', 'by_parser', 'by_agent', 'suggestions', 'in_flight', 'ips_used', 'ip_max',
                                                                           'gaps_live', 'gaps_dead', 'aborted', 'dir')})
        log(f"{seed} / тестовый парсер: {s.get('seconds')} с; запросов {s.get('sent_by_queue')} + повторов {s.get('retried')}, потеряно {s.get('lost')}; "
            f"подсказок {s.get('suggestions')}; статусы {s.get('statuses')}; в пути {s.get('in_flight')}; с адреса до {s.get('ip_max')}; остановлен {s.get('aborted')}")
    else:
        c.update(status=f'ошибка: код {rc}', finished=now())
        log(f'{seed} / тестовый парсер: ОШИБКА, код {rc} (журнал {os.path.basename(log_path)})')
    st.d['now'] = None
    st.save()


def old_test(st: State, out: str, out_base: str) -> None:
    """0.6: карта на 3000 запросов вживую на прежних сидах — один раз, в той же паузе, что и тестовый парсер очередного сида."""
    c = st.d.setdefault('old_test', {})
    time.sleep(20)
    b = any_busy()
    if b:
        c.update(status=f'не запущен: идёт прогон {b}')
        st.save()
        log(f'прежние сиды / тестовый парсер: пул занят прогоном {b} — отложен до следующего сида')
        return
    c.update(status='идёт', started=now())
    st.d['now'] = {'seed': 'прежние сиды', 'parser': 'тестовый парсер', 'stage': 'идёт', 'at': now()}
    st.save()
    try:
        with open(os.path.join(out, 'test-old.log'), 'a', encoding='utf-8') as f:
            f.write(f'=== {now()} {RESEARCH_NEW_EN_BUILD}\n')
            f.flush()
            r = subprocess.run([sys.executable, '-m', 'parser.test_parser_en', '--out-base', out_base, '--seeds', '|'.join(OLD_TEST['seeds']),
                                '--country', OLD_TEST['country'], '--language', LANGUAGE, '--city', OLD_TEST['city'], '--limit', str(TEST_LIMIT),
                                '--pause', str(OLD_TEST['pause'])], cwd=TEST_SRC, stdout=f, stderr=subprocess.STDOUT, timeout=600)
        rc = r.returncode
    except subprocess.TimeoutExpired:
        rc = 'дольше 600 с'
    except Exception as e:                                   # noqa: BLE001
        rc = type(e).__name__
    c.update(status='done' if rc == 0 else f'ошибка: код {rc}', finished=now())
    log(f'прежние сиды / тестовый парсер: код {rc}')
    try:
        r = subprocess.run([sys.executable, '-m', 'parser.test_old_en', '--out-base', out_base], cwd=ROOT, capture_output=True, text=True, timeout=300,
                           preexec_fn=lambda: os.nice(10))
        lines = [x.strip()[:700] for x in (r.stdout or '').splitlines() if '%' in x]
    except Exception as e:                                   # noqa: BLE001
        lines = [f'сверка не прошла: {type(e).__name__}']
    c['compare'] = lines
    for x in lines:
        log('ПРЕЖНИЕ СИДЫ ' + x)
    st.d['now'] = None
    st.save()


def compare_log(st: State, out_base: str) -> None:
    """Сверка тестового парсера с годными ключами исследования по всем сидам, где есть и то и другое (parser/test_compare_en.py) — строки с числами."""
    try:
        r = subprocess.run([sys.executable, '-m', 'parser.test_compare_en', '--out-base', out_base, '--tag', CHAIN_JOB['tag']], cwd=ROOT,
                           capture_output=True, text=True, timeout=600, preexec_fn=lambda: os.nice(10))
        lines = [x.strip()[:700] for x in (r.stdout or '').splitlines() if '%' in x]
    except Exception as e:                                   # noqa: BLE001
        lines = [f'сверка не прошла: {type(e).__name__}']
    st.d['compare'] = lines
    st.save()
    for x in lines:
        log('СВЕРКА ' + x)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description='Исследовательские прогоны EN-парсеров на новых сидах и сразу фильтры')
    ap.add_argument('--out-base', required=True)
    ap.add_argument('--seeds', default='', help='свои сиды через вертикальную черту; не указано — пять новых сидов')
    ap.add_argument('--no-chain', action='store_true')
    ap.add_argument('--no-test', action='store_true')
    a = ap.parse_args(argv)
    seeds = [' '.join(x.split()) for x in a.seeds.split('|') if x.strip()] or list(SEEDS)
    out = os.path.join(a.out_base, 'research-new')
    os.makedirs(out, exist_ok=True)
    st = State(out, seeds)
    log(f'{RESEARCH_NEW_EN_BUILD}: сидов {len(seeds)}, регион {COUNTRY} / {CITY}, парсеры {", ".join(PARSERS)}; медленных адресов {len(SLOW_IPS.split(","))}')
    queue, stop = [], threading.Event()

    def chain_worker():
        while not (stop.is_set() and not queue):
            if not queue:
                time.sleep(5)
                continue
            s = queue.pop(0)
            try:
                chain_seed(st, out, a.out_base, s)
                if st.d['chain'].get(s, {}).get('status') == 'done' and st.d['test'].get(s, {}).get('status') == 'done':      # 0.4
                    compare_log(st, a.out_base)
            except Exception as e:                           # noqa: BLE001
                st.d['chain'].setdefault(s, {}).update(status=f'ошибка: {type(e).__name__}')
                st.save()
                log(f'{s} / фильтры: ошибка {type(e).__name__}')

    th = threading.Thread(target=chain_worker, name='chain', daemon=True)
    th.start()
    for seed in seeds:
        # if all(st.d['runs'][seed].get(p, {}).get('ok') for p in PARSERS) and st.d['chain'].get(seed, {}).get('status') == 'done':
        if (all(st.d['runs'][seed].get(p, {}).get('ok') for p in PARSERS) and st.d['chain'].get(seed, {}).get('status') == 'done'
                and (a.no_test or st.d['test'].get(seed, {}).get('status') == 'done')):                                        # 0.4
            continue
        for parser in PARSERS:
            if st.d['runs'][seed].get(parser, {}).get('ok'):
                continue
            if parser == 'infix' and len(seed.split()) < 2:
                st.d['runs'][seed][parser] = {'ok': False, 'why': 'сид из одного слова — инфикса нет', 'skip': True}
                continue
            res = {}
            for attempt in range(1, TRIES + 1):
                res = run_parser(st, seed, parser)
                res['try'] = attempt
                if res.get('ok'):
                    break
                log(f"{seed} / {parser}: попытка {attempt} не удалась — {res.get('why')}")
                time.sleep(60)
            st.d['runs'][seed][parser] = res
            st.d['now'] = None
            st.save()
            if res.get('ok'):
                log(f"{seed} / {parser}: готов за {res.get('minutes')} мин; запросов {res.get('total_queries')}, сырых ключей {res.get('total_keywords')}, "
                    f"попыток {len(res.get('attempts') or [])}")
        ready = [p for p in PARSERS if st.d['runs'][seed].get(p, {}).get('ok')]
        need = [p for p in PARSERS if not st.d['runs'][seed].get(p, {}).get('skip')]
        if len(ready) == len(need):
            # st.d['seeds_done'].append(seed)
            if seed not in st.d['seeds_done']:
                st.d['seeds_done'].append(seed)
            st.save()
            # log(f'СИД ГОТОВ: {seed} — все прогоны есть, отправлен в фильтры')
            log(f'СИД ГОТОВ: {seed} — все прогоны исследования есть')
            if not a.no_test and st.d['test'].get(seed, {}).get('status') != 'done':                # 0.4: пул свободен — тестовый парсер на этом сиде
                try:
                    test_seed(st, out, a.out_base, seed)
                except Exception as e:                       # noqa: BLE001
                    st.d['test'].setdefault(seed, {}).update(status=f'ошибка: {type(e).__name__}')
                    st.d['now'] = None
                    st.save()
                    log(f'{seed} / тестовый парсер: ошибка {type(e).__name__}')
                if (st.d.get('old_test') or {}).get('status') != 'done':                            # 0.6: прежние сиды — один раз, пул ещё свободен
                    try:
                        old_test(st, out, a.out_base)
                    except Exception as e:                   # noqa: BLE001
                        st.d['now'] = None
                        st.save()
                        log(f'прежние сиды / тестовый парсер: ошибка {type(e).__name__}')
            # if not a.no_chain:
            if not a.no_chain and st.d['chain'].get(seed, {}).get('status') != 'done':
                log(f'{seed}: отправлен в фильтры')
                queue.append(seed)
        else:
            log(f'СИД НЕ ГОТОВ: {seed} — есть {ready}, фильтры не запускаю')
    stop.set()
    th.join(timeout=CHAIN_MAX_SEC + CHAIN_MEM_WAIT_SEC + 600)
    st.d['finished'] = now()
    st.d['now'] = None
    st.save()
    log(f"ВСЁ: сидов готово {len(st.d['seeds_done'])} из {len(seeds)}; фильтры готовы у {sum(c.get('status') == 'done' for c in st.d['chain'].values())}")
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
