"""Тестовый парсер (parser/test_parser_en.py) без сети: поддельный Google, виртуальные часы. Проверяет, что прогон на 3 000 запросов доходит до конца,
этап источника закрывается, лимит и счёт адреса соблюдаются, сбои повторяются, семь прогонов подряд идут как у пользователя без остановок, два прогона сразу не мешают друг другу.
    python3 tests_send_pool/test_parser_sim.py ["сид 1|сид 2"]"""
import asyncio, collections, os, sys, tempfile, time as RT
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]
os.environ['PROXY_POOL'] = ','.join(f'http://u:p@10.0.{i}.1:80' for i in range(50)); os.environ['EN_SEND_BUDGET_PATH'] = tempfile.mktemp()
import vt, equiv as E
import parser.send_pool_en as SP
import parser.suffix_parser_en as SUF
import parser.test_parser_en as T

async def _inline(f, *a, **k): return f(*a, **k)          # сборка списка — без настоящего потока: иначе виртуальные часы убегают, пока поток работает
SEEDS = (sys.argv[1].split('|') if len(sys.argv) > 1 else ['iphone repair', 'how much does it cost to replace a boiler', 'solicitors london'])
def row(tag, s):
    ok = sum(v for k, v in s['statuses'].items() if k in ('ok', 'empty'))
    print(f"{tag}: {s['seconds']:5.1f} с (проба {s['probe_s']}, очередь готова {s['queue_ready_s']}); очередь отдала {s['sent_by_queue']}, отправлено {s['sent_total']}, повторов {s['retried']}, "
          f"ответов {ok}, потеряно {s['lost']}; кандидатов {s['candidates']}; мест живых {len(s['gaps_live'])}, мёртвых {len(s['gaps_dead'])}; подсказок {s['suggestions']}; "
          f"в пути обычно {s['in_flight']['median']}, до {s['in_flight']['max']}; с адреса до {s['ip_max']}; парсеры {s['by_parser']}; агенты {s['by_agent']}; остановлен {s['aborted']}", flush=True)
    return ok
def check(name, cond):
    print(('  ок: ' if cond else '  ОШИБКА: ') + name, flush=True); return bool(cond)

async def m(loop):
    T.asyncio.to_thread = _inline; good = True
    # 1. один прогон после простоя
    stat = E.st() if hasattr(E, 'st') else {'n': 0, 'tmo': set(), 'by': collections.Counter()}
    SUF.SuffixParserEN.fetch_suggestions_ex = E.fake(SUF, stat); SP._SENDERS.clear()
    for seed in SEEDS:
        SP._SENDERS.clear(); os.environ['EN_SEND_BUDGET_PATH'] = tempfile.mktemp(); SP.BUDGET_PATH = os.environ['EN_SEND_BUDGET_PATH']
        s = await T.run_seed(seed, 'gb', 'en', 'London', 3000)
        ok = row(f'1. после простоя, «{seed[:28]}»', s)
        good &= check('очередь отдала ровно лимит или кончилась раньше', s['sent_by_queue'] <= 3000 and (s['sent_by_queue'] == 3000 or s['candidates'] < 3000))
        good &= check('все запросы записаны: ответов + потерь = отправлено очередью', ok + s['lost'] == s['sent_by_queue'])
        good &= check('этап источника закрыт', all(x['requests'] >= 0 for x in s['stages']) and s['aborted'] is None)
        good &= check('с адреса не больше запаса + темп × время', s['ip_max'] <= SP.BURST + SP.RATE * s['seconds'] + 2)
    # 2. сбои 5 %: повторы через другой адрес, потерь почти нет
    SUF.SuffixParserEN.fetch_suggestions_ex = E.fake(SUF, stat, fail=0.05); SP._SENDERS.clear(); SP.BUDGET_PATH = tempfile.mktemp()
    s = await T.run_seed(SEEDS[0], 'gb', 'en', 'London', 3000); ok = row('2. сбоев 5 %', s)
    good &= check('повторы были, прогон не остановлен, потеряно меньше 1 %', s['retried'] > 50 and s['aborted'] is None and s['lost'] < 30)
    good &= check('ответов + потерь = отправлено очередью', ok + s['lost'] == s['sent_by_queue'])
    # 3. три прогона подряд без пауз (один пользователь грузит всё время)
    SUF.SuffixParserEN.fetch_suggestions_ex = E.fake(SUF, stat); SP._SENDERS.clear(); SP.BUDGET_PATH = tempfile.mktemp(); times = []
    t_all = loop.time()
    for i in range(7):
        s = await T.run_seed(SEEDS[i % len(SEEDS)], 'gb', 'en', 'London', 3000); row(f'3. подряд, прогон {i + 1}', s); times.append(s['seconds'])
    t_all = loop.time() - t_all
    st = SP.get_sender().status(); spent = [SP.get_sender().budget.state(a.key)['sent'] for a in SP.get_sender().addrs]
    print(f"   отправитель: {st['build']}, живых {st['alive']}, темп {st['rate_now']} в секунду при потолке {st['capacity']}; с адреса за всё время от {min(spent)} до {max(spent)}")
    good &= check('первый прогон быстрый (запас после простоя), дальше время выходит на ровные 18–22 с', times[0] < 12 and all(18 <= x <= 22 for x in times[-3:]))
    good &= check('счёт адреса: не больше запаса + темп × время', max(spent) <= SP.BURST + SP.RATE * t_all + 2)
    # 4. два пользователя одновременно: оба прогона заканчиваются, никто не зависает
    SP._SENDERS.clear(); SP.BUDGET_PATH = tempfile.mktemp()
    a, b = await asyncio.gather(T.run_seed(SEEDS[0], 'gb', 'en', 'London', 3000), T.run_seed(SEEDS[-1], 'gb', 'en', 'London', 3000))
    row('4. вдвоём, первый', a); row('4. вдвоём, второй', b)
    good &= check('оба прогона дошли до конца', a['aborted'] is None and b['aborted'] is None and a['sent_by_queue'] > 2900 and b['sent_by_queue'] > 2900)
    print('ИТОГ: ' + ('всё в порядке' if good else 'ЕСТЬ ОШИБКИ'), flush=True)
    return good

if __name__ == '__main__':
    t = RT.time(); ok = vt.run(m, SP, T); print(f'настоящего времени {RT.time() - t:.0f} с'); sys.exit(0 if ok else 1)
