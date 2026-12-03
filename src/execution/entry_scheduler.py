"""Two coordinated entry groups; transports return facts, never write positions.

Reservations live only for this batch. They survive individual completions so a
lagging account view cannot spend an earlier group's collateral a second time.
No new first leg starts after stop/unknown; signed hedges are always drained.
"""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextvars import ContextVar, copy_context
from functools import wraps
from dataclasses import dataclass, field
from decimal import Decimal
import threading
import time

from .entry_wait import monitored_completed, order_wait_scope


_task = ContextVar('entry_group_task', default=None)
_submission = ContextVar('entry_submission_lane', default=None)


def current_entry():
    return _task.get()


def entry_submission_for(adapter):
    item = _submission.get()
    return item[1] if item is not None and item[0] is adapter else None


def grouped_entry_submission(method):
    """Own the account lane from durable intent until platform acceptance."""
    @wraps(method)
    def call(self, symbol, side, size, price, slippage_bps, client_order_id, quote, reduce_only=False):
        if current_entry() is None or reduce_only:
            return method(self, symbol, side, size, price, slippage_bps, client_order_id, quote, reduce_only)
        from .orders import fresh_quote
        from .close_dispatch import CloseDispatchBlocked
        lease = None
        try:
            def validate():
                fresh_quote(quote, quote.get('symbol'), size)
                task = current_entry()
                if task is not None and task.batch is not None and task.phase == 'first' and not task.batch.can_start():
                    raise ValueError('已停止新开仓，首腿未发送')
            lease = self._close_dispatch.submission(client_order_id,
                validate=validate)
            with self._close_dispatch.market(quote.get('symbol') or symbol), lease:
                token = _submission.set((self, lease))
                try:
                    return method(self, symbol, side, size, price, slippage_bps, client_order_id, quote, reduce_only)
                finally:
                    _submission.reset(token)
        except (CloseDispatchBlocked, ValueError) as exc:
            if lease is not None and lease.started:
                raise
            return dict(confirmed=True, status='rejected', filled_size=0,
                        submitted=False, error=str(exc))
    return call


@dataclass
class EntryTask:
    batch: object
    prepared: dict
    execution_id: str = ''
    position: object = None
    submitted: bool = False
    notional: float = 0.
    phase: str = 'prepare'
    pool: object = None
    funds: dict = field(default_factory=dict)
    fund_limits: dict = field(default_factory=dict)


@dataclass
class EntryWait:
    futures: tuple


@dataclass(frozen=True)
class BatchProof:
    revision: object


def finish_entry(steps):
    while True:
        try:
            pending = next(steps)
        except StopIteration as result:
            return result.value
        # Preserve the legacy holdings monitor while waiting on one group.
        for _ in monitored_completed(pending.futures):
            break


def entry_io(method, *args, **kwargs):
    """Yield a transport wait, including for a legacy single-group caller."""
    task = current_entry()
    if task is not None:
        pool = task.pool
        future = pool.submit(copy_context().run, method, *args, **kwargs)
        yield EntryWait((future,))
        return future.result()
    # The synchronous wrapper retains its existing monitor and transport pool.
    from .entry_wait import entry_call
    return entry_call(method, *args, **kwargs)


class EntryBatch:
    def __init__(self, strategy, stopping):
        self.strategy, self.stopping = strategy, stopping
        self.tasks = []
        self.lock = threading.RLock()
        self.account_caps = {}

    def pending_slots(self, exclude=None):
        return sum(t is not exclude and t.position is None and t.phase != 'done' for t in self.tasks)

    def extra_notional(self, exclude=None):
        # Positions that are already recorded contribute via strategy totals.
        return sum(max(0., t.notional - (self.strategy._position_paired_notional(t.position)
                   if t.position is not None and t.position.status != 'closed' else 0.))
                   for t in self.tasks if t is not exclude)

    def balance(self, trader, available, task, policy=None):
        from .capital_budget import available_entry_budget
        with self.lock:
            # Keep the configured reserve against the reported collateral,
            # then remove sibling commitments; applying a percentage after
            # subtraction would silently shrink the user's reserve floor.
            usable = (available_entry_budget(available, dict(policy, capital_allocation_mode='per_leg'))
                      if policy is not None else Decimal(str(available)))
            key = id(trader)
            self.account_caps[key] = min(self.account_caps.get(key, usable), usable)
            reserved = sum(t.funds.get(id(trader), Decimal(0)) for t in self.tasks if t is not task)
            divisor = (policy['remaining_slots'] if policy is not None and
                       policy['capital_allocation_mode'] == 'remaining_slots' else 1)
            return max(Decimal(0), self.account_caps[key] - reserved) / divisor

    def reserve(self, trader, amount, task, limit=None):
        with self.lock:
            key, amount = id(trader), Decimal(str(amount))
            if limit is not None:
                task.fund_limits[key] = Decimal(str(limit))
            others = sum(t.funds.get(key, Decimal(0)) for t in self.tasks if t is not task)
            ceiling = min(task.fund_limits.get(key, amount), self.account_caps.get(key, amount+others)-others)
            if not amount.is_finite() or amount < 0 or amount > ceiling:
                raise ValueError('本组及其他在途组的合计额度不足，禁止重复使用余额')
            task.funds[key] = amount

    def release_unsent(self, task):
        if not task.submitted:
            with self.lock:
                task.funds.clear()
                task.notional = 0.

    def can_start(self):
        return not self.strategy.halted_reason and not self.stopping()


def entry_groups(strategy, prepared, *, observe=None, stopping=lambda: False,
                 on_done=None, before_start=None, target_remaining=None, more_prepared=None):
    """At most two groups, with one coordinator and account/market exclusion."""
    queued, active, results = list(prepared), [], []
    batch = EntryBatch(strategy, stopping)
    batch.target_remaining = target_remaining
    observed_at = time.monotonic()
    attempted_symbols = set()
    def resumable(item):
        pending = item['waiting']
        return pending is None or (all if isinstance(pending, EntryWait) else any)(
            f.done() for f in pending.futures)
    def ready_order():
        return any(resumable(item) for item in active)
    with ThreadPoolExecutor(max_workers=4, thread_name_prefix='entry-group-transport') as pool:
        while queued or active:
            urgent = any(t['task'].phase in ('hedge', 'unwind') for t in active)
            ready = ready_order()
            if more_prepared and not ready and not urgent and len(batch.tasks) + len(queued) < 2 and batch.can_start():
                try:
                    extra = more_prepared()
                    if extra is not None:
                        queued.append(extra)
                except Exception as exc:
                    strategy.halted_reason = '跨组开仓候选需核对：' + type(exc).__name__
            # Process known first fills before introducing another first leg.
            hedging = ready or urgent
            occupied = {key for item in active for key in item['markets']}
            for item in list(queued):
                if len(active) >= 2 or len(batch.tasks) >= 2 or hedging or not batch.can_start():
                    break
                if before_start is not None:
                    try:
                        if not before_start():
                            break
                    except Exception as exc:
                        strategy.halted_reason = '跨组开仓配置需核对：' + type(exc).__name__
                        break
                opportunity = item['opportunity']
                if opportunity.symbol in attempted_symbols:
                    queued.remove(item)
                    continue
                occupied_slots = sum(p.status != 'closed' for p in strategy.positions)
                if occupied_slots + batch.pending_slots() >= strategy.max_positions:
                    break
                index = getattr(opportunity, 'route_index', None)
                try:
                    pair = (strategy._route_trader_pairs[index] if index is not None and
                            strategy._route_trader_pairs else (strategy.variational_trader, strategy.lighter_trader))
                except (IndexError, TypeError) as exc:
                    strategy.halted_reason = '跨组开仓路线需核对：' + type(exc).__name__
                    break
                markets = {(id(trader), opportunity.symbol) for trader in pair}
                if markets & occupied:
                    continue
                queued.remove(item)
                attempted_symbols.add(opportunity.symbol)
                task = EntryTask(batch, item, pool=pool)
                batch.tasks.append(task)
                context = copy_context()
                context.run(_task.set, task)
                steps = strategy._entry_steps_scoped(opportunity, _prepared=item)
                active.append(dict(task=task, context=context, steps=steps, markets=markets, waiting=None))
                occupied.update(markets)
            advanced = False
            for item in sorted(list(active), key=lambda i: i['task'].phase not in ('hedge', 'unwind')):
                pending, task = item['waiting'], item['task']
                if not resumable(item):
                    continue
                if pending is None and not batch.can_start():
                    batch.release_unsent(task)
                    task.phase = 'done'
                    active.remove(item)
                    continue
                advanced = True
                try:
                    item['waiting'] = item['context'].run(next, item['steps'])
                except StopIteration as result:
                    active.remove(item)
                    task.phase = 'done'
                    batch.release_unsent(task)
                    results.append((task.prepared['opportunity'], bool(result.value), task.submitted, task.position))
                    if on_done:
                        try:
                            on_done(*results[-1])
                        except Exception as exc:
                            strategy.halted_reason = '跨组开仓记录需核对：' + type(exc).__name__
                except Exception as exc:
                    # Storage/callback errors cannot discard other signed fills.
                    strategy.halted_reason = '跨组开仓状态需核对：' + type(exc).__name__
                    active.remove(item)
                    task.phase = 'done'
                    if task.position is not None and task.position.status != 'closed':
                        task.position.status = 'reconcile_required'
                    results.append((task.prepared['opportunity'], False, task.submitted, task.position))
            now = time.monotonic()
            # A local quote/save may finish before the generator yields. Drain
            # it before candidate preparation or another monitoring pass.
            if ready_order():
                continue
            if active and observe and now - observed_at >= .05:
                observed_at = now
                try:
                    with order_wait_scope(ready_order):
                        if not ready_order():
                            observe()
                except Exception:
                    pass
            if not active:
                # A blocked capacity/stop condition must not spin on the queue.
                if len(batch.tasks) >= 2 or not advanced or not queued or not batch.can_start():
                    break
                continue
            if not advanced:
                pending = {f for item in active for f in item['waiting'].futures if not f.done()}
                wait(pending, timeout=.025, return_when=FIRST_COMPLETED)
    strategy.last_execution_submitted = any(item[2] for item in results)
    return results
