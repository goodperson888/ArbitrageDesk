"""Keep existing holdings observable while a coordinated order awaits I/O.

Only the coordinator calls the monitor. Transport threads cannot mutate strategy
state through this hook. Cooperative group schedulers own any cross-group
overlap; this helper only observes while one call waits. Fast calls have no
polling delay.
"""
import threading
from concurrent.futures import ThreadPoolExecutor, wait, as_completed, FIRST_COMPLETED
from contextlib import contextmanager
from contextvars import ContextVar, copy_context


_pump = ContextVar('entry_wait_pump', default=None)
_ready_order = ContextVar('ready_order_transport', default=None)


def order_wait_ready():
    ready = _ready_order.get()
    return bool(ready and ready())


@contextmanager
def order_wait_scope(ready):
    """Let advisory coordinator work yield when an order result arrives."""
    token = _ready_order.set(ready)
    try:
        yield
    finally:
        _ready_order.reset(token)


class EntryWaitPump:
    def __init__(self, callback, symbol):
        self.callback, self.symbol = callback, symbol
        self.owner = threading.get_ident()
        self.pool = None

    def result(self, future):
        while not future.done():
            wait((future,), timeout=.05)
            if future.done():
                break
            self.observe((future,))
        return future.result()

    def observe(self, futures=()):
        token = _pump.set(None)
        try:
            with order_wait_scope(lambda: any(f.done() for f in futures)):
                if not order_wait_ready():
                    try:
                        self.callback(self.symbol)
                    except Exception:
                        # Advisory work cannot discard a signed order result.
                        pass
        finally:
            _pump.reset(token)

    def call(self, method, *args, **kwargs):
        if self.pool is None:
            self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix='entry-transport')
        future = self.pool.submit(copy_context().run, method, *args, **kwargs)
        return self.result(future)


def _current():
    pump = _pump.get()
    return pump if pump is not None and pump.owner == threading.get_ident() else None


def entry_result(future):
    pump = _current()
    return pump.result(future) if pump else future.result()


def monitored_completed(futures):
    pump = _current()
    if pump is None:
        yield from as_completed(futures)
        return
    pending = set(futures)
    while pending:
        completed, pending = wait(pending, timeout=.05, return_when=FIRST_COMPLETED)
        if not completed:
            pump.observe(pending)
        yield from completed


def entry_call(method, *args, **kwargs):
    pump = _current()
    return pump.call(method, *args, **kwargs) if pump else method(*args, **kwargs)


@contextmanager
def entry_wait_scope(callback, symbol):
    pump = EntryWaitPump(callback, symbol) if callable(callback) else None
    token = _pump.set(pump)
    try:
        yield
    finally:
        _pump.reset(token)
        if pump is not None and pump.pool is not None:
            pump.pool.shutdown(wait=True)
