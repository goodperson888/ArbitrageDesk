"""Bounded, per-position funding singleflights independent of quote workers."""
from concurrent.futures import Future, wait
from datetime import datetime
import math
import threading
import time

from src.execution.read_trace import ReadTrace, track_read
from src.execution.telemetry import safe_reason
from src.execution.funding_cache import (FUNDING_MAX_AGE, FUNDING_REFRESH,
    FUNDING_RETRY, funding_entry, incremental_start, merge_window, usable_funding)


def complete_funding(value):
    if not isinstance(value, dict) or value.get('complete') is not True:
        return False
    amount = value.get('funding_usdc')
    try:
        return not isinstance(amount, bool) and math.isfinite(float(amount))
    except (TypeError, ValueError, OverflowError):
        return False


class ExitFundingReads:
    def __init__(self, lock, cache):
        self.lock, self.cache = lock, cache
        self.jobs, self.failures = {}, {}
        self.retry_after = {}
        self.ledgers, self.events = {}, {}
        self.event_lock = threading.Lock()
        self.closed = False

    def _event(self, trader, symbol, now):
        """Cache-only probes. A reconnect or known settlement wakes refresh."""
        identity = (id(trader), symbol)
        state = self.events.setdefault(identity, {})
        reader = getattr(type(trader), 'reference_health', None)
        if callable(reader):
            try:
                health = reader(trader, symbol)
                connected = bool(health.get('connected'))
                connected_at = health.get('last_connected_at')
                if connected and (state.get('connected') is False or
                        (connected_at is not None and state.get('connected_at') not in (None, connected_at))):
                    state['revision'] = state.get('revision', 0)+1
                state['connected'] = connected
                state['connected_at'] = connected_at
            except Exception:
                pass
        forecast_reader = getattr(type(trader), 'cached_funding_forecast', None)
        reader = forecast_reader or getattr(type(trader), 'cached_reference_quote', None)
        if callable(reader):
            try:
                quote = reader(trader, symbol)
                f = quote if forecast_reader else quote.get('funding') if isinstance(quote, dict) else None
                wall = time.time()
                if isinstance(f, dict) and 0 <= wall-float(f['observed_at']) <= 120:
                    boundary = float(f['next_at'])
                    if math.isfinite(boundary) and wall-30 <= boundary <= wall+86400:
                        if state.get('boundary_wall') != boundary:
                            state.update(boundary_wall=boundary, boundary=now+boundary-wall)
            except Exception:
                pass
        return state

    def request(self, entries, *, wait_seconds=0):
        """Low-frequency refresh, with per-account batching where supported."""
        pending, launches = [], []
        with self.event_lock:
            probes = [(entry, dict(self._event(entry[1], entry[2], time.monotonic()))) for entry in entries]
            while len(self.events) > 128:
                self.events.pop(next(iter(self.events)))
        with self.lock:
            if self.closed:
                return
            for entry, event in probes:
                key, trader, symbol, opened = entry[:4]
                generation = entry[4] if len(entry) > 4 else None
                now = time.monotonic()
                cached = self.cache.get(key)
                boundary = event.get('boundary')
                near = boundary is not None and -30 <= boundary-now <= 30
                token = (generation, event.get('revision', 0))
                changed = cached and isinstance(cached[1], dict) and cached[1].get('_generation', token) != token
                if changed:
                    # Quantity/side changes and reconnects require a fresh read.
                    self.cache.pop(key, None)
                    self.retry_after.pop(key, None)
                    cached = None
                if cached and complete_funding(cached[1]) and boundary is not None and cached[2] < boundary:
                    cached[1]['_valid_until'] = min(cached[1].get('_valid_until', cached[2]+FUNDING_MAX_AGE), boundary)
                if now < self.retry_after.get(key, 0):
                    continue
                if cached:
                    if complete_funding(cached[1]):
                        refresh_age = 5. if near else FUNDING_REFRESH
                        if usable_funding(cached, now) and now-cached[2] < refresh_age:
                            continue
                    elif now-cached[0] < (5. if near else FUNDING_RETRY):
                        continue
                job = self.jobs.get(key)
                if job is not None:
                    pending.append(job[0])
                    continue
                venue = getattr(trader, 'venue', 'unknown')
                if len(self.jobs) >= 16 or sum(j[1].venue == venue for j in self.jobs.values()) >= 4:
                    continue
                future, trace = Future(), ReadTrace('funding', symbol, venue)
                self.jobs[key] = (future, trace)
                pending.append(future)
                launches.append((key, trader, symbol, opened, future, trace, token, dict(event)))
        batches = {}
        for args in launches:
            identity = id(args[1]) if callable(getattr(type(args[1]), 'reconcile_funding_batch', None)) else args[0]
            batches.setdefault(identity, []).append(args)
        for batch in batches.values():
            threading.Thread(target=self._read_batch, args=(batch,), daemon=True, name='position-funding').start()
        if pending and wait_seconds:
            wait(pending, timeout=wait_seconds)

    def _read_batch(self, batch):
        observed, end = time.monotonic(), datetime.now()
        windows = []
        with self.lock:
            for key, trader, symbol, opened, *_ in batch:
                previous = self.ledgers.get(key)
                windows.append((previous, incremental_start(previous, opened, end, observed)))
        trader, trace = batch[0][1], batch[0][5]
        many = getattr(type(trader), 'reconcile_funding_batch', None)
        if len(batch) > 1 and callable(many):
            try:
                with track_read(trace):
                    values = many(trader, [(args[2], window[1], end) for args, window in zip(batch, windows)])
                if not isinstance(values, list) or len(values) != len(batch):
                    raise ValueError('批量资金费返回不完整')
            except Exception as exc:
                for args, window in zip(batch, windows):
                    self._finish(args, window, end, observed, None, safe_reason(exc))
            else:
                for args, window, value in zip(batch, windows, values):
                    self._finish(args, window, end, observed, value, None)
        else:
            for args, window in zip(batch, windows):
                self._read(args, window, end, observed)

    def _read(self, args, window, end, observed):
        key, trader, symbol, opened, future, trace, token, event = args
        settlement, error = None, None
        try:
            with track_read(trace):
                reader = getattr(trader, 'reconcile_funding', None)
                settlement = reader(symbol, window[1], end) if callable(reader) else None
        except Exception as exc:
            error = safe_reason(exc)
        self._finish(args, window, end, observed, settlement, error)

    def _finish(self, args, window, end, observed, settlement, error):
        key, trader, symbol, opened, future, trace, token, event = args
        ledger = None
        if not error and complete_funding(settlement):
            try:
                settlement, ledger = merge_window(window[0], settlement, opened, window[1], end, observed, trace.venue)
                settlement = dict(settlement, _generation=token)
                boundary = event.get('boundary')
                if boundary is not None and observed < boundary:
                    settlement['_valid_until'] = boundary
                if boundary is not None and abs(boundary-observed) <= 30:
                    settlement['_valid_until'] = min(settlement.get('_valid_until', observed+10), observed+10)
            except Exception as exc:
                settlement, error = None, safe_reason(exc)
        value = (time.monotonic(), settlement, observed)
        with self.lock:
            if not self.closed:
                if error or not complete_funding(settlement):
                    previous = self.cache.get(key)
                    if not (previous and complete_funding(previous[1]) and usable_funding(previous, value[0])):
                        self.cache[key] = value
                    boundary = event.get('boundary')
                    near = boundary is not None and abs(boundary-value[0]) <= 30
                    self.retry_after[key] = value[0]+(5. if near else FUNDING_RETRY)
                    self.failures[key] = dict(symbol=symbol, venue=trace.venue,
                        error=error or '资金费记录尚未完整返回',
                        stage=trace.snapshot()['last_failed_stage'])
                else:
                    self.cache[key] = value
                    if ledger is not None:
                        self.ledgers[key] = ledger
                    else:
                        self.ledgers.pop(key, None)
                    self.retry_after.pop(key, None)
                    self.failures.pop(key, None)
                while len(self.cache) > 128:
                    oldest = min(self.cache, key=lambda k: self.cache[k][0])
                    self.cache.pop(oldest)
                    self.failures.pop(oldest, None)
                    self.retry_after.pop(oldest, None)
                    self.ledgers.pop(oldest, None)
                while len(self.failures) > 128:
                    self.failures.pop(next(iter(self.failures)))
            self.jobs.pop(key, None)
        future.set_result(value)

    def diagnostics(self):
        with self.lock:
            jobs = list(self.jobs.values())
            failures = [dict(row) for row in self.failures.values()]
        return dict(active=[trace.snapshot() for _, trace in jobs], failures=failures[-32:])

    def close(self):
        with self.lock:
            self.closed = True
