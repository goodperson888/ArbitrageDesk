"""Bounded close groups; only the calling coordinator writes strategy state."""
from concurrent.futures import wait, FIRST_COMPLETED
from contextvars import Context
from dataclasses import dataclass
import time

from src.execution.entry_wait import monitored_completed


@dataclass
class CloseWait:
    futures: tuple


def finish_close(steps):
    """Drive the same cooperative steps for the legacy single-group caller."""
    while True:
        try:
            pending = next(steps)
        except StopIteration as result:
            return result.value
        for _ in monitored_completed(pending.futures):
            break


class CloseCoordinator:
    """Advance at most two close groups without waiting on transport I/O.

    Entry waits and the normal close loop share this coordinator. Positions
    are still written on the calling thread; contexts do not inherit an
    entry task, route, or its execution diagnostics buffer.
    """
    def __init__(self, strategy):
        self.strategy = strategy
        self.queued, self.active, self.results = [], [], {}
        self.advancing = False

    @property
    def busy(self):
        return bool(self.queued or self.active)

    def futures(self):
        return {f for task in self.active if task['waiting'] is not None
                for f in task['waiting'].futures if not f.done()}

    def _fail(self, position, error):
        self.strategy.halted_reason = '跨组平仓状态需核对：' + type(error).__name__
        if position.status != 'closed':
            position.status = 'reconcile_required'
        try:
            self.strategy._save()
        except Exception:
            # Keep collecting signed receipts even when storage is failing.
            pass
    def _notify(self, callback, position):
        if callback:
            try:
                callback(position)
            except Exception as error:
                self._fail(position, error)
                return False
        return True
    def poll(self, candidates=(), *, ready=lambda p: True, on_start=None,
             on_done=None, stopping=lambda: False):
        if self.advancing:
            return False
        known = set(self.results) | {p.id for p, _ in self.queued} | {
            task['position'].id for task in self.active}
        for position, reason in candidates:
            if position.id not in known:
                self.queued.append((position, reason))
                known.add(position.id)
        self.advancing = True
        advanced = False
        try:
            occupied = {key for task in self.active for key in task['markets']}
            for item in list(self.queued):
                if self.strategy.halted_reason or stopping():
                    self.queued.clear()
                    break
                if len(self.active) >= 2:
                    break
                position, reason = item
                if position.status != 'open' or not ready(position):
                    self.queued.remove(item)
                    continue
                try:
                    traders = self.strategy.position_traders(position)
                except ValueError as error:
                    self._fail(position, error)
                    self.results[position.id] = False
                    self.queued.remove(item)
                    break
                markets = {(id(trader), position.symbol) for trader in traders}
                if markets & occupied:
                    continue
                self.queued.remove(item)
                if not self._notify(on_start, position):
                    self.results[position.id] = False
                    break
                steps = self.strategy._close_position_steps_scoped(position, reason)
                self.active.append(dict(position=position, context=Context(), steps=steps,
                                        markets=markets, waiting=None))
                occupied.update(markets)
            for task in list(self.active):
                # Drain immediately available steps, with bounded local work.
                for _ in range(8):
                    pending = task['waiting']
                    if stopping() and (pending is None or
                            not getattr(task['position'], 'close_started_time', None) and
                            not getattr(task['position'], 'close_attempts', {})):
                        task['context'].run(task['steps'].close)
                        self.results[task['position'].id] = False
                        self.active.remove(task)
                        self._notify(on_done, task['position'])
                        break
                    if pending is not None and not any(f.done() for f in pending.futures):
                        break
                    advanced = True
                    try:
                        task['waiting'] = task['context'].run(next, task['steps'])
                    except StopIteration as result:
                        self.results[task['position'].id] = result.value
                        self.active.remove(task)
                        self._notify(on_done, task['position'])
                        break
                    except Exception as exc:
                        self._fail(task['position'], exc)
                        self.results[task['position'].id] = False
                        self.active.remove(task)
                        self._notify(on_done, task['position'])
                        break
        finally:
            self.advancing = False
        return advanced


def close_groups(strategy, candidates, *, ready=lambda p: True,
                 on_start=None, on_done=None, observe=None, stopping=lambda: False,
                 coordinator=None):
    coordinator = coordinator or CloseCoordinator(strategy)
    observed_at = time.monotonic()
    candidates = list(candidates)
    while candidates or coordinator.busy:
        advanced = coordinator.poll(candidates, ready=ready, on_start=on_start,
                                    on_done=on_done, stopping=stopping)
        candidates = []
        now = time.monotonic()
        if coordinator.active and observe and now-observed_at >= .05:
            observed_at = now
            # Optional telemetry cannot discard a signed order's result.
            try:
                observe()
            except Exception:
                pass
        if coordinator.active and not advanced:
            wait(coordinator.futures(), timeout=.05, return_when=FIRST_COMPLETED)
    results, coordinator.results = coordinator.results, {}
    return results
