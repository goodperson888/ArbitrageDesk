"""Single-use account evidence confined to one coordinated entry attempt."""
import time
import threading
from contextlib import nullcontext
from contextvars import ContextVar
from contextlib import contextmanager
from decimal import Decimal, ROUND_DOWN
from functools import wraps

from .history import TradeHistory
from .telemetry import stage
from .entry_margin import EntryMargin

_expected_positions = ContextVar('grid_expected_positions', default=None)


def account_transaction(confirmed_return=False):
    """Invalidate around signed settings/cancels, including ambiguous errors."""
    def decorate(fn):
        @wraps(fn)
        def call(self, *args, **kwargs):
            with self.account_mutation() as mutation:
                result = fn(self, *args, **kwargs)
                mutation['confirmed'] = confirmed_return or (
                    isinstance(result, dict) and result.get('confirmed') is True)
                return result
        return call
    return decorate


@contextmanager
def expected_entry_positions(evidence):
    """Scope exact existing exposure to one coordinator execution, never a flag."""
    token = _expected_positions.set((TradeHistory.current_execution_id(), evidence))
    try:
        yield
    finally:
        _expected_positions.reset(token)


class EntryPrecheckMixin:
    supports_parallel_discovery = True
    execution_history = None
    precheck_max_age = 2.0

    @contextmanager
    def _entry_check_guard(self):
        from .entry_scheduler import current_entry
        if current_entry() is None:
            with self.lock:
                yield
            return
        # Budget checks serialize against other checks, not against urgent
        # hedge signing. Never hold the account send lane over a slow GET.
        with self.lock:
            lock = getattr(self, '_entry_budget_lock', None)
            if lock is None:
                lock = self._entry_budget_lock = threading.RLock()
        with lock:
            yield

    def _attempt_value(self, name):
        return getattr(self, '_attempt_' + name, {}).get(TradeHistory.current_execution_id())

    def _set_attempt_value(self, name, value):
        values = getattr(self, '_attempt_' + name, None)
        if values is None:
            values = {}
            setattr(self, '_attempt_' + name, values)
        key = TradeHistory.current_execution_id()
        if value is None:
            values.pop(key, None)
        else:
            values[key] = value

    @property
    def _entry_precheck(self):
        return self._attempt_value('precheck')

    @_entry_precheck.setter
    def _entry_precheck(self, value):
        self._set_attempt_value('precheck', value)

    @property
    def _entry_capital_policy(self):
        return self._attempt_value('capital_policy')

    @_entry_capital_policy.setter
    def _entry_capital_policy(self, value):
        self._set_attempt_value('capital_policy', value)

    def start_account_snapshots(self, *, background_ready=None):
        if not callable(getattr(type(self), 'read_entry_account_state', None)):
            return
        from .account_snapshot import AccountSnapshotCache
        cache = getattr(self, '_account_snapshot_cache', None)
        if cache is None or cache.stop_event.is_set():
            previous = cache
            cache = AccountSnapshotCache(self.read_entry_account_state,
                                         self.account_snapshot_identity,
                                         self.account_snapshot_revision)
            if previous is not None:
                with previous.lock:
                    cache.uncertain = previous.uncertain or bool(previous.mutations)
                    cache.retry_at, cache.error = previous.retry_at, previous.error
                    cache.background_ready = previous.background_ready
            self._account_snapshot_cache = cache
        if background_ready is not None:
            cache.background_ready = background_ready
        watch = getattr(type(self), 'start_account_watch', None)
        if callable(watch):
            self.start_account_watch()
        cache.start()

    def stop_account_snapshots(self):
        cache = getattr(self, '_account_snapshot_cache', None)
        if cache is not None:
            cache.stop()
        watch = getattr(type(self), 'stop_account_watch', None)
        if callable(watch):
            self.stop_account_watch()

    def account_snapshot_revision(self):
        return None

    def account_mutation(self):
        cache = getattr(self, '_account_snapshot_cache', None)
        return cache.mutation() if cache is not None else nullcontext({'confirmed': False})

    def account_reconciled(self, confirmed):
        cache = getattr(self, '_account_snapshot_cache', None)
        if cache is not None:
            cache.reconciled(confirmed)

    def release_entry_precheck(self):
        self.invalidate_entry_precheck()
        self._set_attempt_value('hedge_precheck', None)
        self._entry_capital_policy = None
        self._set_attempt_value('entry_notional', None)
        cache = getattr(self, '_account_snapshot_cache', None)
        if cache is not None:
            cache.release(TradeHistory.current_execution_id())

    def validate_entry_position(self, symbol, signed_quantity, side):
        actual = Decimal(str(signed_quantity))
        scope = _expected_positions.get()
        expected = None
        if scope and scope[0] and scope[0] == TradeHistory.current_execution_id():
            expected = scope[1].get((id(self), symbol))
        if expected is None:
            if actual != 0:
                raise ValueError('已有账户敞口，禁止叠加')
            return
        expected = Decimal(str(expected))
        if (not actual.is_finite() or not expected.is_finite() or expected == 0 or
                abs(actual - expected) > max(Decimal('0.00000001'), abs(expected) * Decimal('0.000001')) or
                (expected > 0) != (side in ('buy', 'long'))):
            raise ValueError('网格现有持仓与已记录层的合计数量或方向不符')

    def invalidate_entry_precheck(self):
        self._entry_precheck = None

    def entry_capital_balance(self, balance, symbol, side):
        """Reapply the same attempt's budget when fresh account checks run.

        An expired submission proof may fall back to validate_order; that
        path must not silently spend the reserved portion of the account.
        """
        from .entry_scheduler import current_entry
        task = current_entry()
        evidence = getattr(self, '_entry_capital_policy', None)
        policy = None
        if evidence is not None and evidence[0] == TradeHistory.current_execution_id():
            normalized = 'buy' if side in ('buy','long') else 'sell'
            if symbol != evidence[1] or normalized != evidence[2]:
                raise ValueError('资金预算与本次订单不匹配，首腿未提交')
            policy = evidence[3]
        if task is not None:
            return task.batch.balance(self, balance, task, policy)
        from .capital_budget import available_entry_budget
        return available_entry_budget(balance, policy) if policy is not None else Decimal(str(balance))

    def entry_margin(self, symbol, account_state, *, market=None):
        """Adapters opt in only with venue evidence already available locally."""
        return EntryMargin()

    def entry_capital_evidence(self):
        proof = self._entry_precheck
        if proof is None or len(proof) < 10:
            return None
        margin = proof[9]
        return dict(venue=self.venue, margin_fraction=float(margin.fraction),
                    margin_source=margin.source,
                    collateral_required_usdc=float(margin.required(
                        self._attempt_value('entry_notional') or 0)))

    def precheck_order(self, symbol, quantity, side, *, allow_resize=False,
                       reference_price=None, quantity_step=None, cost_bps=0, capital_policy=None):
        with self._entry_check_guard():
            from .entry_scheduler import current_entry, BatchProof
            task = current_entry()
            self.invalidate_entry_precheck()
            self._set_attempt_value('hedge_precheck', None)
            execution_id = TradeHistory.current_execution_id()
            self._entry_capital_policy = ((execution_id, symbol, 'buy' if side in ('buy','long') else 'sell',
                                          dict(capital_policy)) if capital_policy is not None else None)
            if capital_policy is not None and not execution_id:
                raise ValueError('资金预算缺少执行身份，首腿未提交')
            cache = getattr(self, '_account_snapshot_cache', None)
            # Known sibling sends may be awaiting terminal receipts. Read the
            # account then subtract their reservations, never borrow its stale
            # exclusive proof or bypass an unresolved submission.
            if task is not None and cache is not None:
                with cache.lock:
                    if cache.uncertain:
                        raise ValueError('账户有待核对订单，禁止新开仓')
                    busy = bool(cache.mutations)
                snapshot = cache.get() if busy else cache.refresh()
            else:
                snapshot = cache.refresh() if cache is not None else None
            state = snapshot[0] if snapshot is not None else None
            checked_at, token = (snapshot[1:] if snapshot is not None else (time.monotonic(), None))
            margin = self.entry_margin(symbol, state) if state is not None else EntryMargin()
            margin = EntryMargin(margin.fraction, Decimal(str(cost_bps)), margin.source)
            revision = self.account_snapshot_revision() if task is not None else None
            balance_reader = getattr(type(self), 'entry_available_balance', None)
            if capital_policy is not None and (not allow_resize or not callable(balance_reader)):
                raise ValueError('当前平台不支持资金预算预检，首腿未提交')
            if allow_resize and callable(balance_reader):
                if state is None:
                    state = self.read_entry_account_state()
                    rule = self.entry_margin(symbol, state)
                    margin = EntryMargin(rule.fraction, Decimal(str(cost_bps)), rule.source)
                balance = Decimal(str(self.entry_available_balance(state)))
                price, step = Decimal(str(reference_price)), Decimal(str(quantity_step))
                costs = Decimal(str(cost_bps))
                if (not balance.is_finite() or balance < 0 or not price.is_finite() or price <= 0 or
                        not step.is_finite() or step <= 0 or not costs.is_finite() or costs < 0):
                    raise ValueError('账户缩量依据无效，首腿未提交')
                balance = self.entry_capital_balance(balance, symbol, side)
                affordable = balance / (price * margin.per_notional)
                quantity = min(Decimal(str(quantity)),
                               (affordable / step).to_integral_value(rounding=ROUND_DOWN) * step)
                if quantity <= 0:
                    if task is not None and any(t is not task and t.funds.get(id(self), 0) > 0 for t in task.batch.tasks):
                        raise ValueError('其他在途组已预占可用额度，本组暂不提交')
                    raise ValueError('资金预留后额度不足，首腿未提交' if capital_policy is not None else
                                     '可用保证金不足，缩量后低于数量精度，首腿未提交')
            if state is not None:
                evidence = self.validate_order(symbol, quantity, side=side, account_state=state)
            else:
                evidence = self.validate_order(symbol, quantity, side=side)
            if task is not None:
                if revision != self.account_snapshot_revision():
                    raise ValueError('读取期间账户状态已变化，需重新核验')
                token = BatchProof(revision)
                if allow_resize and callable(balance_reader):
                    task.batch.reserve(self, margin.required(Decimal(str(quantity)) * price), task, limit=balance)
            elif snapshot is not None:
                cache.reserve(execution_id, token)
            if execution_id and isinstance(evidence, dict):
                balance = self.entry_capital_balance(evidence.get('available_balance'), symbol, side)
                if balance.is_finite() and balance >= 0:
                    self._entry_precheck = (execution_id, symbol, Decimal(str(quantity)),
                                            side, balance, checked_at,
                                            Decimal(str(evidence.get('min_base_amount') or 0)),
                                            Decimal(str(evidence.get('min_quote_amount') or 0)), token, margin)
                    self._set_attempt_value('entry_notional', Decimal(str(quantity)) * Decimal(str(reference_price))
                        if reference_price is not None else None)
            return Decimal(str(quantity))

    def resize_entry_precheck(self, symbol, quantity, side):
        """Narrow existing evidence to the same smaller paired quantity, no I/O."""
        proof = self._entry_precheck
        amount = Decimal(str(quantity))
        if (proof is None or proof[0] != TradeHistory.current_execution_id() or
                proof[1] != symbol or proof[3] != side or not 0 < amount <= proof[2]):
            self.invalidate_entry_precheck()
            raise ValueError('缩量账户凭据已变化，首腿未提交')
        self._entry_precheck = (*proof[:2], amount, *proof[3:])
        notional = self._attempt_value('entry_notional')
        if notional is not None:
            self._set_attempt_value('entry_notional', notional * amount / proof[2])
        from .entry_scheduler import current_entry
        task = current_entry()
        if task is not None and id(self) in task.funds:
            task.batch.reserve(self, task.funds[id(self)] * amount / proof[2], task)

    def _entry_precheck_matches(self, proof, symbol, quantity, side, quote, *, committed=False):
        if proof is None:
            return False
        execution_id, checked_symbol, checked_size, checked_side, balance, checked_at, min_size, min_notional, token = proof[:9]
        age = time.monotonic() - checked_at
        required = Decimal(str(quantity)) * max(Decimal(str(quote['bid'])), Decimal(str(quote['ask'])))
        if len(proof) >= 10:
            required = proof[9].required(required)
        cache = getattr(self, '_account_snapshot_cache', None)
        from .entry_scheduler import BatchProof, current_entry
        if isinstance(token, BatchProof):
            task = current_entry()
            if (task is None or task.execution_id != execution_id or
                    token.revision != self.account_snapshot_revision() or
                    (cache is not None and cache.uncertain)):
                return False
        elif token is not None:
            if cache is None:
                return False
            if committed:
                with cache.lock:
                    if cache.owner != execution_id or token != cache._token():
                        return False
            elif not cache.valid_proof(execution_id, token):
                return False
        return (execution_id == TradeHistory.current_execution_id() and
                symbol == checked_symbol and Decimal(str(quantity)) == checked_size and
                side == checked_side and age >= 0 and (committed or age <= self.precheck_max_age) and
                checked_size >= min_size and
                checked_size * min(Decimal(str(quote['bid'])), Decimal(str(quote['ask']))) >= min_notional and
                required.is_finite() and 0 < required <= balance)

    def arm_entry_hedge_precheck(self, symbol, quantity, side, quote, window_seconds):
        """Commit a fresh proof to this pair, before the first leg can send.

        Only a connected private account stream permits a bounded extension.
        It never renews a shared snapshot or authorizes another entry attempt.
        """
        from .account_evidence import AccountEvidence
        proof = self._entry_precheck
        if not self._entry_precheck_matches(proof, symbol, quantity, side, quote):
            raise ValueError('第二腿账户凭据已过期或变化，首腿未提交')
        revision = self.account_snapshot_revision()
        if not isinstance(revision, tuple) or not revision or revision[0] is not True:
            return
        evidence = AccountEvidence(self, symbol, quantity, side,
                                   seconds=min(float(window_seconds), self.precheck_max_age))
        evidence.deadline = min(evidence.deadline, proof[5] + 5)
        self._set_attempt_value('hedge_precheck', (proof, evidence, False))

    def activate_entry_hedge_precheck(self, symbol, quantity, side):
        item = self._attempt_value('hedge_precheck')
        if item is None:
            return
        proof, evidence, _ = item
        amount = Decimal(str(quantity))
        if (proof is not self._entry_precheck or symbol != proof[1] or side != proof[3]
                or not 0 < amount <= proof[2]):
            self._set_attempt_value('hedge_precheck', None)
            return
        self.resize_entry_precheck(symbol, amount, side)
        evidence.size = amount
        self._set_attempt_value('hedge_precheck', (self._entry_precheck, evidence, True))

    def consume_entry_precheck(self, symbol, quantity, side, quote, reduce_only=False):
        proof = self._entry_precheck
        item = self._attempt_value('hedge_precheck')
        self.invalidate_entry_precheck()
        self._set_attempt_value('hedge_precheck', None)
        if reduce_only:
            return False
        committed = bool(item is not None and item[0] is proof and item[2]
                         and item[1].consume(self, symbol, quantity, side))
        return self._entry_precheck_matches(proof, symbol, quantity, side, quote, committed=committed)

    def close_position_from_proof(self, symbol, side, size, client_order_id, proof, quote=None,
                                  reduce_only=True, slippage_bps=10):
        """Consume one complete retry check in the transport that sends it."""
        from .account_evidence import close_account_evidence
        from .orders import direction, fresh_quote
        from src.common.market_data import age_seconds
        if reduce_only is not True:
            raise ValueError('平仓必须只减仓')
        close_side = 'sell' if direction(side) == 'buy' else 'buy'
        # Prefer a newer native book that arrived during account checking.
        # These hooks only inspect memory; they must not create another GET.
        if (callable(getattr(type(self), 'cached_sizing_book', None))
                and callable(getattr(type(self), 'quote_from_sizing_book', None))):
            book = self.cached_sizing_book(symbol, float(size))
            if book is not None:
                old_age = age_seconds(quote.get('updated_at')) if isinstance(quote, dict) else None
                book_age = age_seconds(book.get('fetched_at'))
                if old_age is None or book_age is not None and 0 <= book_age < old_age:
                    try:
                        quote = self.quote_from_sizing_book(symbol, size, book)
                    except (ValueError, KeyError, TypeError, ArithmeticError):
                        pass
        try:
            if not isinstance(quote, dict):
                raise ValueError('持仓行情待更新，平仓条件暂无法判断')
            fresh_quote(quote, symbol, size)
            age = age_seconds(quote.get('updated_at'))
            if age is None or not 0 <= age <= 2:
                raise ValueError('持仓报价过期，平仓条件暂无法判断')
        except (ValueError, TypeError):
            quote = self.get_executable_quote(symbol, size)
        with close_account_evidence(proof):
            return self.place_order(symbol, close_side, size,
                price=quote['bid' if close_side == 'sell' else 'ask'],
                slippage_bps=slippage_bps, client_order_id=client_order_id,
                quote=quote, reduce_only=True)

    def refresh_entry_reservation(self, quantity, quote, cost_bps):
        """Reprice the existing reservation locally after the sized re-quote."""
        from .entry_scheduler import current_entry
        task = current_entry()
        if task is not None and id(self) in task.funds:
            required = Decimal(str(quantity)) * max(Decimal(str(quote['bid'])), Decimal(str(quote['ask'])))
            proof = self._entry_precheck
            margin = proof[9] if proof is not None and len(proof) >= 10 else EntryMargin()
            required = EntryMargin(margin.fraction, Decimal(str(cost_bps)), margin.source).required(required)
            task.batch.reserve(self, required, task)

    @contextmanager
    def transport_stage(self, name, symbol):
        history = self.execution_history
        if history is None:
            yield
            return
        history.append('stage_started', symbol=symbol, stage=name,
                       execution_total_ms=TradeHistory.current_elapsed_ms())
        with stage(history, name, symbol):
            yield
