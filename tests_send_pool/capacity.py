"""Сколько людей тянет пул: модель на виртуальных часах с настоящим кодом send_pool_en, сети нет.

    python3 tests_send_pool/capacity.py --size 3000 --users 1,2,3,5                    # подряд, без пауз
    python3 tests_send_pool/capacity.py --size 3000 --users 3,5,8 --pause 60-240       # каждый запускает прогон раз в 1–4 минуты
    python3 tests_send_pool/capacity.py --size 3000 --users 8,12,20 --pause 60-240 --ips 100
Поддельный Google блокирует адрес на час после --limit запросов за 15 минут (3 005 — самая ранняя блокировка в журналах)."""
import argparse, os, sys
sys.path[:0] = [os.path.dirname(os.path.abspath(__file__)), os.path.dirname(os.path.dirname(os.path.abspath(__file__)))]
import vt, sim
import parser.send_pool_en as SP

ap = argparse.ArgumentParser(); ap.add_argument('--size', type=int, default=3000); ap.add_argument('--users', default='1,2,3,5'); ap.add_argument('--pause', default=''); ap.add_argument('--ips', type=int, default=50); ap.add_argument('--hours', type=float, default=1.0); ap.add_argument('--limit', type=int, default=3005); a = ap.parse_args()
sim.pool = lambda tmp: SP.SendPool(proxies=[f'http://p{i}' for i in range(1, a.ips + 1)], budget=SP.Budget(tmp), client_factory=sim.Client)
sim.SLOWSET = {x + 50 * k for x in sim.SLOWSET for k in range(1 + a.ips // 50)}
think = tuple(map(float, a.pause.split('-'))) if a.pause else (0, 0)
print(f'адресов {a.ips}, потолок {SP.WINDOW_MAX} за 15 минут, запас {SP.BURST}, пауза {SP.PAUSE_SEC} с', flush=True)
for u in map(int, a.users.split(',')): vt.run(lambda l, u=u: sim.users(l, u, a.hours, a.size, think, limit=a.limit), SP)
