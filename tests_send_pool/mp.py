"""Общий файл счётчиков: 5 процессов берут запросы с одних и тех же адресов — вместе не больше запаса и ровного темпа."""
import multiprocessing as M, sys, time, os, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import parser.send_pool_en as SP
def w(path, q, T):
    b = SP.Budget(path, burst=100, rate=200.0); n = [0] * 3; t0 = time.time(); ops = 0
    while time.time() - t0 < T:
        for k in range(3):
            ops += 1
            if b.take(1001 + 2 * k)[0] == 0: n[k] += 1
        time.sleep(0.0002)
    q.put((n, ops))
if __name__ == '__main__':
    p = tempfile.mktemp(); q = M.Queue(); T = 4.0; SP.Budget(p, 100, 200.0).take(1); ps = [M.Process(target=w, args=(p, q, T)) for _ in range(5)]; t0 = time.time()
    [x.start() for x in ps]; r = [q.get() for _ in ps]; [x.join() for x in ps]; dt = time.time() - t0
    print('взято по адресам', [sum(a[k] for a, _ in r) for k in range(3)], 'можно не больше', round(100 + 200 * dt), '; операций', sum(o for _, o in r), f'за {dt:.1f} с')
    b = SP.Budget(p, 100, 200.0); t = time.perf_counter()
    for _ in range(20000): b.take(7)
    print(f'одна операция {(time.perf_counter() - t) / 20000 * 1e6:.0f} мкс'); os.remove(p)
    b = SP.Budget('/proc/нет/файла'); print('без файла:', b.path, b.take(5)); b.charge(5, 150); print('после charge 150:', b.take(5), b.state(5)); b.rest(5, time.time() + 100, True); print('отдых:', b.take(5), b.state(5))
