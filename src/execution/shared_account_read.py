"""One bounded passive account GET shared by all monitored symbols."""
import copy
import threading
import time
from concurrent.futures import Future
from contextlib import contextmanager


class SharedAccountRead:
    def __init__(self):
        self.lock = threading.Lock()
        self.epoch, self.mutations = 0, 0
        self.cached, self.pending, self.failure = None, None, None

    @contextmanager
    def mutation(self):
        with self.lock:
            self.epoch += 1
            self.mutations += 1
            self.cached = self.failure = None
        try:
            yield
        finally:
            with self.lock:
                self.epoch += 1
                self.mutations -= 1
                self.cached = self.failure = None

    def read(self, reader):
        with self.lock:
            if self.mutations:
                raise ValueError('账户有执行中订单，等待持仓重新核验')
            now, epoch = time.monotonic(), self.epoch
            if self.cached and self.cached[0] == epoch and 0 <= now-self.cached[1] <= .5:
                return copy.deepcopy(self.cached[2])
            if self.failure and self.failure[0] == epoch and now < self.failure[1]:
                raise self.failure[2]
            if self.pending is not None:
                future, pending_epoch = self.pending
                if pending_epoch != epoch:
                    raise ValueError('账户快照已有读取任务，等待后台重试')
                owner = False
            else:
                future, owner = Future(), True
                self.pending = future, epoch
        if owner:
            try:
                value = reader()
                with self.lock:
                    if epoch == self.epoch and not self.mutations:
                        self.cached = epoch, now, value
                        self.failure = None
                future.set_result(value)
            except Exception as exc:
                with self.lock:
                    if epoch == self.epoch:
                        self.cached = None
                        self.failure = epoch, time.monotonic()+max(5, float(getattr(exc, 'retry_after_seconds', 0))), exc
                future.set_exception(exc)
            finally:
                with self.lock:
                    if self.pending and self.pending[0] is future:
                        self.pending = None
        value = future.result(timeout=3)
        with self.lock:
            if epoch != self.epoch or self.mutations:
                raise ValueError('账户读取期间状态已变化，请重新核对')
        return copy.deepcopy(value)
