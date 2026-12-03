"""In-memory stages for GET-only tasks; never retain requests or credentials."""
from contextlib import contextmanager
from contextvars import ContextVar
import threading
import time


_current = ContextVar('position_read_trace', default=None)


def current_read_kind():
    trace = _current.get()
    return trace.kind if trace is not None and trace.kind in ('account', 'quote', 'grid', 'entry') else None


class ReadTrace:
    def __init__(self, kind, symbol, venue=None):
        self.kind, self.symbol, self.venue = kind, symbol, venue
        self.started = time.monotonic()
        self.lock = threading.Lock()
        self.steps = {}
        self.last_failed_stage = None

    def snapshot(self):
        now = time.monotonic()
        with self.lock:
            steps = [dict(stage=stage, venue=venue, age_seconds=round(max(0, now-started), 3))
                     for stage, venue, started in self.steps.values()]
            failed = dict(self.last_failed_stage) if self.last_failed_stage else None
        return dict(kind=self.kind, symbol=self.symbol, venue=self.venue,
                    age_seconds=round(max(0, now-self.started), 3), stages=steps,
                    last_failed_stage=failed)


@contextmanager
def track_read(trace):
    token = _current.set(trace)
    try:
        yield
    finally:
        _current.reset(token)


@contextmanager
def read_phase(stage, venue=None):
    trace = _current.get()
    if trace is None:
        yield
        return
    token = object()
    with trace.lock:
        trace.steps[token] = (stage, venue, time.monotonic())
    try:
        yield
    except Exception:
        with trace.lock:
            trace.last_failed_stage = dict(stage=stage, venue=venue)
        raise
    finally:
        with trace.lock:
            trace.steps.pop(token, None)
