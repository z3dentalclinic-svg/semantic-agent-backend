"""Виртуальное время: цикл событий прыгает к ближайшему таймеру — часы нагрузки считаются за секунды."""
import asyncio, os, sys, types, time as _rt
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
class VLoop(asyncio.SelectorEventLoop):
    def __init__(self):
        super().__init__(); self._vt = 1000.0
    def time(self): return self._vt
    def _run_once(self):
        if not self._ready and self._scheduled:
            w = self._scheduled[0]._when
            if w > self._vt: self._vt = w
        super()._run_once()
BASE = 1_798_000_000.0
def patch(mod, loop):
    ft = types.SimpleNamespace(**{k: getattr(_rt, k) for k in dir(_rt) if not k.startswith('_')})
    ft.time = lambda: BASE + loop._vt
    mod.time = ft
def run(coro_fn, *mods):
    loop = VLoop(); asyncio.set_event_loop(loop)
    for m in mods: patch(m, loop)
    try: return loop.run_until_complete(coro_fn(loop))
    finally:
        for t in asyncio.all_tasks(loop): t.cancel()
        loop.run_until_complete(asyncio.sleep(0)); loop.close()
