"""Single-use account evidence for an exact order; never persisted or logged."""
from contextlib import contextmanager
from contextvars import ContextVar
from decimal import Decimal
import threading
import time


_close_evidence = ContextVar('close_account_evidence', default=None)
_close_evidence_required = ContextVar('close_account_evidence_required', default=False)


class AccountEvidence:
    def __init__(self, adapter, symbol, size, side, seconds=2):
        self.adapter = adapter
        self.identity = adapter.account_snapshot_identity()
        self.revision = adapter.account_snapshot_revision()
        self.cache = getattr(adapter, '_account_snapshot_cache', None)
        self.generation = self.cache.generation if self.cache is not None else None
        self.symbol, self.size, self.side = symbol, Decimal(str(size)), side
        self.started = time.monotonic()
        self.deadline = self.started + seconds
        self.used = False
        self.lock = threading.Lock()

    def current(self, adapter, symbol, size, side, *, consumed=False):
        cache = getattr(adapter, '_account_snapshot_cache', None)
        if (self.used and not consumed or adapter is not self.adapter or symbol != self.symbol
                or Decimal(str(size)) != self.size or side != self.side
                or not self.started <= time.monotonic() <= self.deadline
                or self.identity != adapter.account_snapshot_identity()
                or self.revision != adapter.account_snapshot_revision() or cache is not self.cache):
            return False
        if cache is not None:
            with cache.lock:
                if (cache.stop_event.is_set() or cache.mutations or cache.uncertain
                        or cache.generation != self.generation):
                    return False
        return True

    def consume(self, adapter, symbol, size, side):
        with self.lock:
            valid = self.current(adapter, symbol, size, side)
            self.used = True
            return valid


@contextmanager
def close_account_evidence(proof, *, required=False):
    token = _close_evidence.set(proof)
    required_token = _close_evidence_required.set(required)
    try:
        yield
    finally:
        _close_evidence_required.reset(required_token)
        _close_evidence.reset(token)


def consume_close_evidence(adapter, symbol, size, side):
    proof = _close_evidence.get()
    if proof is None:
        if _close_evidence_required.get():
            raise ValueError('平仓账户核验缺失，等待整组重新准备')
        return False
    valid = proof.consume(adapter, symbol, size, side)
    if not valid:
        if _close_evidence_required.get():
            raise ValueError('平仓账户核验已变化或过期，等待整组重新准备')
        _close_evidence.set(None)  # The transport must perform its normal fresh check.
    return valid


def recheck_close_evidence(adapter, symbol, size, side):
    proof = _close_evidence.get()
    if proof is not None and not proof.current(adapter, symbol, size, side, consumed=True):
        raise ValueError('账户读取期间状态已变化，请重新核对')
