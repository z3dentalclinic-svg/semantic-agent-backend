"""
Send Pool EN v0.1 — общая отправка запросов EN-парсеров: одна очередь на все парсеры, агентов и пользователей
(решение Andrew 31.12.2026: «да, но нужно рассчитывать, что пользователи будут грузить парсер всё время и у него не будет остановок»).

Зачем. Раньше каждый прогон сам открывал 50 клиентов на каждый этап и слал агентов по очереди: простой между этапами, а два прогона сразу —
двойной темп на адрес и блокировка. Теперь запросы всех прогонов идут через один отправитель на процесс.

Как держится темп. У каждого адреса свой счётчик «ведро с запасом»:
  • запас BURST запросов копится, пока адрес простаивает, и тратится на быстрой паузе PAUSE_SEC — прогон после простоя идёт быстро;
  • запас пополняется ровно, RATE запросов в секунду; когда он кончился, адрес не встаёт, а идёт этим ровным темпом сколько угодно часов;
  • за любые 15 минут с адреса уходит не больше BURST + RATE × 900 = WINDOW_MAX запросов.
Откуда WINDOW_MAX = 2900 (журналы 90 прогонов, 21 млн запросов, parser/net_capacity_en.py): самая ранняя блокировка Google пришла на 3 005 запросах
за 15 минут; в полосе 2 750–3 000 чисто прошла 1 761 четверть часа, блокировок 0; 9 декабря пул отработал 301 минуту подряд на 156 запр./с без 403.

Счётчики лежат в общем файле (BUDGET_PATH): их видят и сервис, и отдельные процессы исследований — пул адресов у них один.

Порядок. Прогон, начатый раньше, обслуживается первым; если ему сейчас нечего слать (ждёт ответов, чтобы собрать следующий план),
адреса берут запросы следующего. prio: 0 — прогоны пользователей, 1 — исследования (идут, только когда у пользователей пусто).

Сбои. Таймаут TIMEOUT_SEC; запрос со сбоем уходит через другой адрес (до RETRIES повторов). 403: новый клиент и ещё одна попытка; если 403 и на нём —
адрес заблокирован: отдыхает REST_403_SEC, а его ровный темп на сутки снижается на 15%. Пять сбоев сети подряд — отдых REST_NET_SEC.
Живых адресов нет — запросы записываются как error:no_live_ip, прогон не зависает.
"""
import asyncio
import collections
import hashlib
import logging
import os
import random
import struct
import threading
import time
from typing import Awaitable, Callable, Dict, Iterable, List, Optional, Tuple

import httpx

try:
    import fcntl
    import mmap
except ImportError:                       # Windows: общий файл не нужен, счётчики живут в процессе
    fcntl = mmap = None

try:
    from utils.proxy_pool import ProxyPool
except ImportError:
    try:
        from proxy_pool import ProxyPool
    except ImportError:
        ProxyPool = None

# SEND_POOL_EN_BUILD = "send_pool_en_0.1"
SEND_POOL_EN_BUILD = "send_pool_en_0.2"   # прогон может брать запросы у источника (очередь карты решает по ответам, что слать дальше): SendRun.attach_source
logger = logging.getLogger(__name__)

WINDOW_SEC = 900.0                        # окно, за которое Google считает запросы адреса
WINDOW_MAX = 2900                         # не больше стольких запросов с адреса за любые 15 минут
BURST = 100                               # запас адреса после простоя, запросов
RATE = (WINDOW_MAX - BURST) / WINDOW_SEC  # ровный темп без остановок, запросов в секунду с адреса (3,11)
PAUSE_SEC = 0.15                          # пауза потока между запросами, пока есть запас (проверено всем пулом 31.12.2026)
WORKERS = 2                               # одновременных запросов на адрес
TIMEOUT_SEC = 2.0                         # дольше 2 с отвечает один запрос из 1 300 — его быстрее повторить через другой адрес
ROTATE_EVERY = 250                        # новый клиент на адресе каждые N запросов (403 на 440–620-м даёт cookie старого клиента)
CLOSE_OLD_AFTER_SEC = 15.0                # прежний клиент закрывается через столько секунд — за это время дойдут его запросы
RETRIES = 2                               # повторов запроса со сбоем
FAILS_IN_ROW = 5                          # сбоев сети подряд — и адрес отдыхает REST_NET_SEC
REST_NET_SEC = 60.0
REST_403_SEC = 63 * 60.0                  # заблокированный адрес: на 58-й минуте ещё закрыт, на 63-й открыт
REST_AGAIN_SEC = 300.0                    # после отдыха снова 403 — ещё пять минут
BLOCK_SCALE = 0.85                        # после блокировки ровный темп адреса ниже на 15% ...
BLOCK_SCALE_MIN = 0.40
BLOCK_SCALE_SEC = 24 * 3600.0             # ... на сутки
IDLE_CLOSE_SEC = 45.0                     # столько без запросов — клиенты закрываются, потоки гаснут
OK_STATUSES = ("ok", "empty")
BLOCK_STATUSES = ("http_403", "rate_limit")
BUDGET_PATH = os.getenv("EN_SEND_BUDGET_PATH") or "/var/data/en_send_pool/budget_v1.bin"


def _key_of(proxy: Optional[str]) -> int:
    """Метка адреса для общего файла: хеш строки прокси (сама строка в файл не пишется)."""
    return int.from_bytes(hashlib.sha256((proxy or "-").encode()).digest()[:8], "little") | 1


class Budget:
    """
    Счётчики адресов. Одна запись — 64 байта: ключ, запас, время пополнения, отдых до, множитель темпа, до какого времени он действует,
    отправлено всего, отдыхов. Файл общий для процессов: каждая операция — под замком fcntl (десятки микросекунд). Нет файла или Windows — словарь в процессе.
    """
    REC = struct.Struct("<QdddddQQ")
    SLOTS = 512

    def __init__(self, path: Optional[str] = None, burst: float = BURST, rate: float = RATE):
        self.burst, self.rate = float(burst), float(rate)
        self._lock = threading.Lock()
        self._mem: Dict[int, list] = {}
        self._slot: Dict[int, int] = {}
        self._mm = self._fd = None
        self.path = None
        if path and fcntl is not None:
            try:
                os.makedirs(os.path.dirname(path), exist_ok=True)
                fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o660)
                size = self.REC.size * self.SLOTS
                fcntl.flock(fd, fcntl.LOCK_EX)
                try:
                    if os.fstat(fd).st_size < size:
                        os.ftruncate(fd, size)
                finally:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                self._mm, self._fd, self.path = mmap.mmap(fd, size), fd, path
            except OSError as e:
                logger.warning(f"[SendPoolEN] общий файл счётчиков недоступен ({type(e).__name__}) — счётчики только в этом процессе")
                self._mm = self._fd = None

    # ── доступ к записи: под замком процесса и файла ──
    def _find(self, key: int) -> int:
        i = self._slot.get(key)
        if i is not None and struct.unpack_from("<Q", self._mm, i * self.REC.size)[0] == key:
            return i
        start, old = key % self.SLOTS, (float("inf"), 0)
        for d in range(self.SLOTS):
            i = (start + d) % self.SLOTS
            k, _tok, t = struct.unpack_from("<Qdd", self._mm, i * self.REC.size)
            if k == key:
                self._slot[key] = i
                return i
            if k == 0:
                break
            old = min(old, (t, i))
        else:
            i = old[1]                     # таблица заполнена адресами, которых давно нет в пуле, — занять место самого старого
        self.REC.pack_into(self._mm, i * self.REC.size, key, self.burst, time.time(), 0.0, 1.0, 0.0, 0, 0)
        self._slot[key] = i
        return i

    def _do(self, key: int, fn: Callable[[list], object]):
        with self._lock:
            if self._mm is None:
                r = self._mem.setdefault(key, [key, self.burst, time.time(), 0.0, 1.0, 0.0, 0, 0])
                return fn(r)
            fcntl.flock(self._fd, fcntl.LOCK_EX)
            try:
                off = self._find(key) * self.REC.size
                r = list(self.REC.unpack_from(self._mm, off))
                out = fn(r)
                self.REC.pack_into(self._mm, off, *r)
                return out
            finally:
                fcntl.flock(self._fd, fcntl.LOCK_UN)

    def _refill(self, r: list, now: float) -> float:
        """Пополнить запас к моменту now → ровный темп адреса сейчас."""
        rate = self.rate * (r[4] if now < r[5] else 1.0)
        dt = now - r[2]
        if dt > 0:
            r[1] = min(self.burst, r[1] + dt * rate)
            r[2] = now
        elif dt < -5:                      # часы перевели назад — не ждать прошлого времени
            r[2] = now
        return rate

    def take(self, key: int) -> Tuple[float, bool]:
        """(0, False) — запрос можно слать, он уже посчитан; (сколько секунд ждать, True — адрес отдыхает после сбоев / False — кончился запас)."""
        def f(r):
            now = time.time()
            if r[3] > now:
                return r[3] - now, True
            rate = self._refill(r, now)
            if r[1] >= 1.0 - 1e-6:
                r[1] -= 1.0
                r[6] += 1
                return 0.0, False
            return (1.0 - r[1]) / rate, False
        return self._do(key, f)

    def give_back(self, key: int) -> None:
        """Запрос не ушёл — вернуть."""
        def f(r):
            r[1] = min(self.burst, r[1] + 1.0)
            r[6] = max(0, r[6] - 1)
        self._do(key, f)

    def charge(self, key: int, n: int) -> None:
        """Запросы, ушедшие с адреса мимо очереди (блоки «человеческая сессия» и «мобильный»): запас уходит в минус и отрабатывается."""
        def f(r):
            self._refill(r, time.time())
            r[1] -= n
            r[6] += n
        self._do(key, f)

    def rest(self, key: int, until: float, blocked: bool) -> None:
        def f(r):
            r[3] = max(r[3], until)
            r[7] += 1
            if blocked:
                now = time.time()
                r[4] = max(BLOCK_SCALE_MIN, (r[4] if now < r[5] else 1.0) * BLOCK_SCALE)
                r[5] = now + BLOCK_SCALE_SEC
        self._do(key, f)

    def state(self, key: int) -> dict:
        def f(r):
            now = time.time()
            rate = self._refill(r, now)
            return {"tokens": round(r[1], 1), "rate": round(rate, 3), "rest_sec": max(0.0, round(r[3] - now, 1)), "sent": r[6], "rests": r[7]}
        return self._do(key, f)


class _Addr:
    __slots__ = ("proxy", "key", "label", "client", "n", "fails", "sus", "rest_until", "rested_at", "leased", "inflight", "workers", "gone", "sent", "rot")

    def __init__(self, proxy, label):
        self.proxy, self.key, self.label = proxy, _key_of(proxy), label
        self.client, self.n, self.fails, self.sus = None, 0, 0, None
        self.rest_until = self.rested_at = 0.0
        self.leased, self.inflight, self.workers, self.gone, self.sent = False, 0, 0, False, 0
        self.rot = {"count": 0, "403": 0}


class _Job:
    __slots__ = ("sq", "agent", "stage", "attempt", "bad")

    def __init__(self, sq, agent, stage):
        self.sq, self.agent, self.stage, self.attempt, self.bad = sq, agent, stage, 0, None


class SendStage:
    """Часть плана прогона (обычно один агент). await stage.wait() — все её запросы записаны."""

    def __init__(self, name: str, agent: str, total: int):
        self.name, self.agent, self.total, self.left = name, agent, total, total
        self.statuses: collections.Counter = collections.Counter()
        self.retried = 0
        self.t0 = self.t1 = None
        self.labels: set = set()
        self._done = asyncio.Event()
        self.open = False                 # v0.2: этап источника — запросы ещё добавляются, окончание объявляет прогон
        if not total:
            self._done.set()

    async def wait(self) -> "SendStage":
        await self._done.wait()
        return self

    def log_row(self) -> dict:
        return {"stage": self.name, "agent": self.agent, "requests": self.total, "ips": len(self.labels),
                "statuses": dict(sorted(self.statuses.items())), "retried": self.retried,
                "seconds": round((self.t1 or time.time()) - (self.t0 or time.time()), 1), "rotations": {}, "mode": "shared"}


class SendRun:
    """
    Один прогон парсера в общей очереди.
      fetch(sq, client, agent, last, label) → статус; last=True — повторов больше не будет, сбой надо записать
      unsent(sq, agent, status)             — запрос не отправлен (прогон остановлен или нет живых адресов)
      planned()                             — сколько запросов в прогоне всего (для порога сбоев)
    """

    def __init__(self, sender: "SendPool", fetch: Callable[..., Awaitable[str]], unsent: Callable[[object, str, str], None], name: str = "", prio: int = 0,
                 skip: Iterable[str] = (), fail_share: Optional[float] = None, planned: Optional[Callable[[], Optional[int]]] = None):
        self.sender, self.fetch, self.unsent, self.name, self.prio = sender, fetch, unsent, name, int(prio)
        self.skip = set(skip or ())
        self.fail_share, self.planned = fail_share, planned
        self.q: collections.deque = collections.deque()
        self.seq = sender._next_seq()
        self.stages: List[SendStage] = []
        self.sent = self.fails = self.retried = 0
        self.aborted: Optional[dict] = None
        self.dead: Dict[str, dict] = {}
        self.t0 = time.time()
        self.closed = False
        # v0.2: источник запросов (см. attach_source)
        self._src: Optional[Callable[[], Iterable]] = None
        self._src_left: Optional[Callable[[], int]] = None
        self._src_stage: Optional[SendStage] = None
        self._src_buf: collections.deque = collections.deque()
        self._src_wait = False

    # ── v0.2: источник вместо готового списка ──
    def attach_source(self, pull: Callable[[], Iterable], name: str = "source", agent: str = "mix",
                      remaining: Optional[Callable[[], int]] = None) -> SendStage:
        """
        Запросы прогона выдаёт источник, а не готовый план: pull() → список пар (запрос, агент) — что слать дальше, или пустой список
        («пока нечего»: источник ждёт ответов на уже отправленное). Отправитель зовёт pull() прямо перед отправкой, после паузы адреса.
        Ответ источник получает в fetch прогона; после каждого записанного запроса отправитель спрашивает источник снова.
        Этап закончен, когда pull() вернул пусто, а в пути, в повторах и в запасе у прогона ничего нет. remaining() — сколько запросов
        источник ещё собирается выдать (для eta и status). Повторы сбойных запросов по-прежнему лежат в run.q.
        """
        st = SendStage(name, agent, 0)
        st.open = True
        st._done.clear()
        self.stages.append(st)
        self._src, self._src_left, self._src_stage, self._src_wait = pull, remaining, st, False
        self._src_buf.clear()
        if self.aborted or self.closed:
            self._src_end()
            return st
        self.sender._kick()
        return st

    def _src_ready(self) -> bool:
        """Есть ли смысл спрашивать источник: он жив и либо в запасе есть запросы, либо после его «пока нечего» уже пришёл ответ."""
        return self._src is not None and not self.closed and not self.aborted and (bool(self._src_buf) or not self._src_wait)

    def _src_pull(self) -> None:
        st = self._src_stage
        try:
            items = list(self._src() or ())
        except Exception as e:                           # noqa: BLE001 — ошибка источника не должна ронять поток адреса
            logger.error(f"[SendPoolEN] источник прогона {self.name}: {type(e).__name__}: {str(e)[:120]}")
            self.aborted = self.aborted or {"stage": st.name, "reason": f"source:{type(e).__name__}", "at_s": round(time.time() - self.t0, 1)}
            self._src_end()
            return
        if items:
            for sq, agent in items:
                self._src_buf.append(_Job(sq, agent, st))
            st.total += len(items)
            st.left += len(items)
        else:
            self._src_wait = True
            if st.left <= 0:                             # пусто, и ждать больше нечего: источник кончился
                self._src_end()

    def _src_next(self) -> Optional[_Job]:
        if not self._src_ready():
            return None
        if not self._src_buf:
            self._src_pull()
        return self._src_buf.popleft() if self._src_buf else None

    def _src_end(self) -> None:
        """Источник больше не спрашивается; этап закончится, когда запишутся запросы, которые ещё в пути."""
        st, self._src = self._src_stage, None
        if st is not None and st.open:
            st.open = False
            if st.left <= 0 and not st._done.is_set():
                st.t1 = time.time()
                st._done.set()

    def _src_remaining(self) -> int:
        if self._src is None:
            return 0
        try:
            return len(self._src_buf) + max(0, int(self._src_left())) if self._src_left else len(self._src_buf)
        except Exception:                                # noqa: BLE001
            return len(self._src_buf)

    def submit(self, agent: str, plan: Iterable, name: Optional[str] = None, front: bool = False) -> SendStage:
        """Поставить запросы в очередь прогона. front=True — вперёд остальных запросов этого прогона."""
        plan = list(plan)
        st = SendStage(name or agent, agent, len(plan))
        self.stages.append(st)
        jobs = [_Job(sq, agent, st) for sq in plan]
        if self.aborted or self.closed:
            self._drop(jobs, "error:aborted")
            return st
        if front:
            self.q.extendleft(reversed(jobs))
        else:
            self.q.extend(jobs)
        if jobs:
            self.sender._kick()
        return st

    def _drop(self, jobs: Iterable[_Job], status: str) -> None:
        for j in jobs:
            try:
                self.unsent(j.sq, j.agent, status)
            except Exception as e:                       # noqa: BLE001
                logger.warning(f"[SendPoolEN] запись неотправленного запроса: {type(e).__name__}")
            if status != "error:aborted":
                self.fails += 1
            self._finish(j, status)

    def _finish(self, j: _Job, status: str) -> None:
        s = j.stage
        s.statuses[status] += 1
        s.left -= 1
        # if s.left <= 0 and not s._done.is_set():
        if s.left <= 0 and not s.open and not s._done.is_set():      # v0.2: этап источника закрывает _src_end
            s.t1 = time.time()
            s._done.set()
        if s is self._src_stage and self._src is not None:           # v0.2: записан ответ — источник мог открыть новые запросы
            self._src_wait = False
            if s.left <= 0 and not self._src_buf:
                self._src_pull()                                     # в пути пусто: либо источник даст ещё, либо он кончился
            if self._src is not None:
                self.sender._kick()

    def abort(self, why: dict, status: str = "error:aborted") -> None:
        """Остановить прогон: всё, что ещё не отправлено, записывается как неотправленное."""
        if self.aborted is None and why is not None:
            self.aborted = dict(why)
        # jobs, self.q = list(self.q), collections.deque()
        jobs, self.q = list(self.q) + list(self._src_buf), collections.deque()      # v0.2: и запас источника
        self._src_buf.clear()
        self._src_end()
        self._drop(jobs, status)

    def check_fails(self, stage_name: str, reason: Optional[str] = None) -> None:
        pl = self.planned() if self.planned else None
        if self.fail_share is None or self.aborted or not pl or self.fails <= self.fail_share * pl:
            return
        why = {"stage": stage_name, "fails": self.fails, "planned": pl, "at_s": round(time.time() - self.t0, 1)}
        if reason:
            why["reason"] = reason
        self.abort(why)

    def close(self) -> None:
        """Прогон закончен или отменён: его запросы уходят из очереди без записи."""
        self.closed = True
        self.q.clear()
        self._src_buf.clear()                            # v0.2
        self._src = None
        for s in self.stages:
            if not s._done.is_set():
                s.t1 = time.time()
                s._done.set()
        self.sender._forget(self)


class SendPool:
    """Отправитель на один цикл событий. Брать через get_sender()."""

    def __init__(self, proxies: Optional[List[str]] = None, budget: Optional[Budget] = None, client_factory: Optional[Callable] = None):
        self._proxies_fixed = list(proxies) if proxies is not None else None
        self.budget = budget or Budget(BUDGET_PATH)
        self._client_factory = client_factory
        self._ctx = None
        self.addrs: List[_Addr] = []
        self.runs: List[SendRun] = []
        self._seq = 0
        self._have = asyncio.Event()
        self._recent: collections.deque = collections.deque(maxlen=60000)
        self._bg: set = set()
        self._sync_addrs()

    # ── адреса ──
    def _sync_addrs(self) -> None:
        if self._proxies_fixed is not None:
            px = self._proxies_fixed
        else:
            px = []
            if ProxyPool and hasattr(ProxyPool, "get_all_proxies"):
                px = list(dict.fromkeys(ProxyPool.get_all_proxies()))
            if not px:
                px = [os.getenv("GOOGLE_PROXY_URL") or None]
        old = {a.proxy: a for a in self.addrs}
        new = []
        for i, p in enumerate(px):
            a = old.pop(p, None) or _Addr(p, "")
            a.label, a.gone = f"ip{i + 1:02d}", False
            new.append(a)
        for a in old.values():                           # адрес убрали из списка провайдера: его потоки гаснут сами
            a.gone = True
        self.addrs = new

    def labels(self) -> Dict[Optional[str], str]:
        return {a.proxy: a.label for a in self.addrs}

    def _alive(self, run: Optional[SendRun] = None) -> List[_Addr]:
        now = time.time()
        return [a for a in self.addrs if not a.gone and a.rest_until <= now and not (run and a.label in run.skip)]

    # ── клиенты ──
    def _new_client(self, a: _Addr):
        if self._client_factory:
            c = self._client_factory(a.proxy)
        else:
            if self._ctx is None:
                self._ctx = httpx.create_ssl_context()   # один на всех: 50 клиентов создаются за 0,06 с вместо 0,57
            c = httpx.AsyncClient(proxy=a.proxy, verify=self._ctx)
        try:
            c._fgs_timeout = TIMEOUT_SEC                 # читает fetch_suggestions_ex парсеров
        except Exception:                                # noqa: BLE001
            pass
        return c

    async def _close(self, c, delay: float = 0.0) -> None:
        try:
            if delay:
                await asyncio.sleep(delay)
            await c.aclose()
        except Exception:                                # noqa: BLE001
            pass

    def _spawn(self, coro) -> asyncio.Task:
        t = asyncio.ensure_future(coro)
        self._bg.add(t)
        t.add_done_callback(self._bg.discard)
        return t

    def _rotate(self, a: _Addr, reason: str) -> None:
        old, a.client, a.n = a.client, self._new_client(a), 0
        a.rot[reason] += 1
        if old is not None:
            self._spawn(self._close(old, CLOSE_OLD_AFTER_SEC))

    # ── очередь ──
    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def open_run(self, fetch, unsent, **kw) -> SendRun:
        self._sync_addrs()
        run = SendRun(self, fetch, unsent, **kw)
        self.runs.append(run)
        self.runs.sort(key=lambda r: (r.prio, r.seq))
        return run

    def _forget(self, run: SendRun) -> None:
        if run in self.runs:
            self.runs.remove(run)
        self._mark()

    def _pending(self) -> bool:
        """v0.2: есть что слать — в очереди какого-нибудь прогона или у его источника."""
        return any(r.q or r._src_ready() for r in self.runs)

    def _mark(self) -> None:
        # if any(r.q for r in self.runs):
        if self._pending():
            self._have.set()
        else:
            self._have.clear()

    def _kick(self) -> None:
        """Есть новые запросы: разбудить потоки, недостающие — запустить; живых адресов нет — записать запросы как неотправленные."""
        self._mark()
        if self._fail_if_dead():
            return
        for a in self.addrs:
            while a.workers < WORKERS:
                a.workers += 1
                self._spawn(self._worker(a))

    def _fail_if_dead(self) -> bool:
        dead = False
        for run in list(self.runs):
            # if run.q and not self._alive(run):
            if (run.q or run._src_ready()) and not self._alive(run):
                dead = True
                # jobs, run.q = list(run.q), collections.deque()
                # name = jobs[0].stage.name
                jobs, run.q = list(run.q) + list(run._src_buf), collections.deque()      # v0.2
                run._src_buf.clear()
                name = jobs[0].stage.name if jobs else (run._src_stage.name if run._src_stage else "source")
                if run._src is not None:                 # источнику слать не через что: прогон остановлен
                    run.aborted = run.aborted or {"stage": name, "reason": "no_live_ip", "at_s": round(time.time() - run.t0, 1)}
                    run._src_end()
                run._drop(jobs, "error:no_live_ip")
                run.check_fails(name, "no_live_ip")
        if dead:
            self._mark()
        # return dead and not any(r.q for r in self.runs)
        return dead and not self._pending()

    def _pop(self, a: _Addr) -> Optional[Tuple[SendRun, _Job]]:
        for run in self.runs:
            q = run.q
            # if not q or a.label in run.skip:
            #     continue
            if a.label in run.skip:
                continue
            if not q:                                    # v0.2: повторов нет — следующий запрос даёт источник прогона
                job = run._src_next() if run._src is not None else None
                if job is None:
                    continue
                return run, job
            i, n = 0, min(len(q), 8)
            while i < n and q[i].bad == a.key:           # этот запрос только что не прошёл через этот адрес — пусть возьмёт другой
                i += 1
            if i >= n:
                if len(self._alive(run)) > 1:
                    continue
                i = 0
            job = q[i]
            del q[i]
            return run, job
        return None

    async def _worker(self, a: _Addr) -> None:
        stop = False
        try:
            await asyncio.sleep(random.uniform(0, 0.05))  # потоки не стартуют в одну миллисекунду
            while not a.gone:
                if not self._have.is_set():
                    try:
                        await asyncio.wait_for(self._have.wait(), IDLE_CLOSE_SEC)
                    except asyncio.TimeoutError:
                        return
                    continue
                if a.leased:
                    await asyncio.sleep(0.2)
                    continue
                w, resting = self.budget.take(a.key)
                if w > 0:
                    if resting and a.rest_until < time.time() + w - 1:      # отдых назначил другой процесс
                        a.rest_until = time.time() + w
                        self._fail_if_dead()
                    await asyncio.sleep(min(w, 5.0))
                    continue
                got = None if a.leased else self._pop(a)
                if got is None:
                    self.budget.give_back(a.key)
                    self._mark()
                    await asyncio.sleep(0.05 if self._have.is_set() else 0)
                    continue
                # if not any(r.q for r in self.runs):
                if not self._pending():                  # v0.2
                    self._have.clear()
                await self._send(a, *got)
                await asyncio.sleep(PAUSE_SEC)
        except asyncio.CancelledError:
            stop = True
            raise
        except Exception as e:                           # noqa: BLE001
            logger.error(f"[SendPoolEN] поток {a.label} остановлен: {type(e).__name__}: {str(e)[:120]}")
        finally:
            a.workers -= 1
            if not stop and self._have.is_set() and not a.gone and a.workers < WORKERS:
                self._spawn(self._revive())
            if not stop and a.workers <= 0 and a.client is not None and not a.inflight:
                c, a.client, a.n = a.client, None, 0
                self._spawn(self._close(c))

    async def _revive(self) -> None:
        """Поток упал, а очередь не пуста — через секунду запустить недостающие."""
        await asyncio.sleep(1.0)
        # if any(r.q for r in self.runs):
        if self._pending():                              # v0.2
            self._kick()

    async def _send(self, a: _Addr, run: SendRun, job: _Job) -> None:
        if a.client is None:
            a.client, a.n = self._new_client(a), 0
        elif a.n >= ROTATE_EVERY:
            self._rotate(a, "count")
        c = a.client
        a.n += 1
        a.inflight += 1
        a.sent += 1
        run.sent += 1
        s = job.stage
        s.t0 = s.t0 or time.time()
        s.labels.add(a.label)
        self._recent.append(time.time())
        last = job.attempt >= RETRIES
        try:
            st = str(await run.fetch(job.sq, c, job.agent, last, a.label))
        except asyncio.CancelledError:
            raise
        except Exception as e:                           # noqa: BLE001 — ошибка разбора ответа не должна ронять поток адреса
            logger.warning(f"[SendPoolEN] запрос: {type(e).__name__}")
            st, last = f"error:{type(e).__name__}", True
            try:
                run.unsent(job.sq, job.agent, st)
            except Exception:                            # noqa: BLE001
                pass
        finally:
            a.inflight -= 1
        self._after(a, run, job, st, c, last)

    def _after(self, a: _Addr, run: SendRun, job: _Job, st: str, c, last: bool) -> None:
        # 1. запрос: повтор через другой адрес или итог
        retry = (st in BLOCK_STATUSES or st.startswith("error:")) and not last
        if run.closed:
            pass
        elif retry and not run.aborted:
            if st not in BLOCK_STATUSES:                 # 403 — вина адреса, а не запроса: повтор за ним не числится, иначе запрос терялся бы
                job.attempt += 1
            job.bad = a.key
            job.stage.retried += 1
            run.retried += 1
            run.q.appendleft(job)
            self._kick()                                 # остальные адреса могли погасить потоки — запрос должен взять кто-то другой
        else:
            if retry:                                    # прогон остановлен, пока запрос был в пути: сбой не записан — записать
                run._drop([job], "error:aborted")
            else:
                if st not in OK_STATUSES:
                    run.fails += 1
                run._finish(job, st)
                run.check_fails(job.stage.name)
        # 2. адрес
        if st in BLOCK_STATUSES:
            if a.sus is None:
                a.sus = c
                if a.client is c:
                    self._rotate(a, "403")
            elif c is not a.sus:
                self._rest(a, st, True)
        elif st.startswith("error:"):
            a.fails += 1
            if a.fails >= FAILS_IN_ROW:
                self._rest(a, st, False)
        else:
            a.fails, a.sus = 0, None

    def _rest(self, a: _Addr, st: str, blocked: bool) -> None:
        now = time.time()
        if a.rest_until > now:
            return
        again = blocked and now - a.rested_at < 120      # отдых только что кончился, а Google ещё не открыл адрес
        sec = REST_NET_SEC if not blocked else REST_AGAIN_SEC if again else REST_403_SEC
        a.rest_until, a.fails, a.sus = now + sec, 0, None
        a.rested_at = a.rest_until if blocked else a.rested_at
        self.budget.rest(a.key, a.rest_until, blocked and not again)
        logger.warning(f"[SendPoolEN] {a.label}: {st} — отдых {sec / 60:.0f} мин")
        if blocked:
            for r in self.runs:
                r.dead[a.label] = {"stage": "shared", "last_status": st}
        self._fail_if_dead()

    # ── адреса в отдельное пользование (блоки «человеческая сессия» и «мобильный») ──
    def lease(self, n: int, charge: int = 80) -> "_Lease":
        return _Lease(self, n, charge)

    # ── что происходит ──
    def rate_now(self, sec: float = 20.0) -> float:
        now, k = time.time(), 0
        for t in reversed(self._recent):
            if t < now - sec:
                break
            k += 1
        return k / sec

    def capacity(self) -> float:
        """Сколько запросов в секунду пул держит без остановок."""
        return sum(self.budget.state(a.key)["rate"] for a in self._alive())

    def eta(self, run: SendRun) -> float:
        """Через сколько секунд примерно уйдёт всё, что сейчас стоит в очереди до этого прогона и у него самого."""
        k = 0
        for r in self.runs:
            # k += len(r.q)
            k += len(r.q) + r._src_remaining()           # v0.2
            if r is run:
                break
        spare = sum(max(0.0, self.budget.state(a.key)["tokens"]) for a in self._alive())
        return max(0.0, k - spare) / max(0.1, self.capacity())

    def status(self) -> dict:
        now = time.time()
        return {"build": SEND_POOL_EN_BUILD, "ips": len(self.addrs), "alive": len(self._alive()),
                "resting": {a.label: round(a.rest_until - now) for a in self.addrs if a.rest_until > now},
                "rate_now": round(self.rate_now(), 1), "capacity": round(self.capacity(), 1),
                "runs": [{"name": r.name, "prio": r.prio, "queued": len(r.q) + r._src_remaining(), "sent": r.sent, "eta_sec": round(self.eta(r))} for r in self.runs],
                "window_max": WINDOW_MAX, "shared_counter": bool(self.budget.path)}


class _Lease:
    """
    Адреса с наибольшим запасом во временное пользование: очередь их не трогает.
      proxies = await lease.take(); готовые сопрограммы блоков → await lease.run(coros) — адреса возвращаются при любом исходе.
    charge — сколько запросов блок отправит с адреса мимо очереди: они сразу записываются в счётчик.
    """

    def __init__(self, sender: SendPool, n: int, charge: int):
        self.s, self.n, self.charge, self.a = sender, n, int(charge), []

    async def take(self) -> List[Optional[str]]:
        al = [a for a in self.s._alive() if not a.leased] or list(self.s.addrs)
        al.sort(key=lambda a: -self.s.budget.state(a.key)["tokens"])
        self.a = al[:self.n]
        try:
            for a in self.a:
                a.leased = True
            t0 = time.time()
            while any(a.inflight for a in self.a) and time.time() - t0 < 12:
                await asyncio.sleep(0.05)
        except BaseException:
            self.release()
            raise
        out = [self.a[i % len(self.a)] for i in range(self.n)]
        for a in out:
            self.s.budget.charge(a.key, self.charge)
        return [a.proxy for a in out]

    async def run(self, coros: Iterable[Awaitable]) -> list:
        try:
            return await asyncio.gather(*coros, return_exceptions=True)
        finally:
            self.release()

    def release(self) -> None:
        for a in self.a:
            a.leased = False
        self.a = []


_SENDERS: Dict[int, Tuple[object, SendPool]] = {}


def get_sender() -> SendPool:
    """Отправитель текущего цикла событий: в сервисе он один на все прогоны."""
    loop = asyncio.get_running_loop()
    for k, (lp, _s) in list(_SENDERS.items()):
        if lp.is_closed():
            del _SENDERS[k]
    it = _SENDERS.get(id(loop))
    if it is None or it[0] is not loop:
        it = _SENDERS[id(loop)] = (loop, SendPool())
    return it[1]
