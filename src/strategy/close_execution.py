"""Parallel reduce-only exits; only the coordinator mutates durable positions."""
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from copy import deepcopy
import math
import time

from src.common.market_data import age_seconds
from src.execution.orders import direction, fresh_quote
from src.execution.entry_wait import entry_result, monitored_completed
from src.execution.close_scheduler import CloseWait, finish_close
from src.execution.position_monitor import PositionReadUnavailable
from src.strategy.position_routes import for_position


class CloseRetryReads:
    """Overlap required residual account/quote reads; never place orders."""
    def __init__(self):
        self.pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix='close-retry-read')
        self.pending = {}
        self.quotes = {}
        self.proofs = {}
        self.initial = set()
        self.required = set()
        self.initial_started = None
        self.account_read_ms = {}
        self.account_resume_ms = {}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.pool.shutdown(wait=False, cancel_futures=True)

    def read_steps(self, reader, *args):
        future = self.pool.submit(copy_context().run, reader, *args)
        while not future.done():
            yield CloseWait((future,))
        return future.result()

    @staticmethod
    def token(position, name, side, size):
        previous = position.close_order_results.get(name, {})
        return (position.id, position.symbol, name, side, size,
                position.close_attempts.get(name), previous.get('client_order_id'))

    def start(self, position, leg, *, quote=False, reuse_account=False):
        name, trader, side, size = leg
        token = self.token(position, name, side, size)
        # Only request a quote once the coordinator knows a retry is needed.
        # Peer-receipt speculation remains account-only; unknown/zero-pair
        # results must not cause an unnecessary market request.
        quote_reader = getattr(trader, 'get_executable_quote', None)
        if (quote and getattr(trader, 'supports_close_quote_reuse', False) is True
                and callable(quote_reader) and (name not in self.quotes or self.quotes[name][0] != token)):
            self.quotes[name] = (token, self.pool.submit(
                copy_context().run, quote_reader, position.symbol, size))
        if name in self.pending and self.pending[name][0] == token:
            return
        reader = getattr(trader, 'position_snapshot', None)
        if not callable(reader):
            return
        symbol = position.symbol
        def read():
            started = time.monotonic()
            prepare = getattr(type(trader), 'prepare_close_retry', None)
            if callable(prepare):
                snapshot, proof = trader.prepare_close_retry(symbol, side, size,
                    **({'reuse_account': True} if reuse_account else {}))
                return snapshot, started, proof, time.monotonic()
            return reader(symbol), started, None, time.monotonic()
        self.pending[name] = (token, self.pool.submit(copy_context().run, read))

    def snapshot(self, position, leg):
        return finish_close(self.snapshot_steps(position, leg))

    def snapshot_steps(self, position, leg, *, refresh_stale=True):
        name, trader, side, size = leg
        cached = self.pending.pop(name, None)
        if cached and cached[0] == self.token(position, name, side, size):
            while not cached[1].done():
                yield CloseWait((cached[1],))
            snapshot, started, proof, finished = entry_result(cached[1])
            self.account_read_ms[name] = round((finished - started) * 1000, 3)
            self.account_resume_ms[name] = round((time.monotonic() - finished) * 1000, 3)
            # A slow peer must not turn speculative evidence into a stale
            # authorization. The coordinator still checks exact size/side.
            if 0 <= time.monotonic() - started <= 2:
                if proof is not None:
                    self.proofs[name] = (self.token(position, name, side, size), proof)
                return snapshot
            if not refresh_stale:
                raise PositionReadUnavailable('双平账户准备已过期，等待下一轮新鲜核验')
        elif not refresh_stale:
            raise PositionReadUnavailable('双平账户准备缺失，等待下一轮新鲜核验')
        def read():
            if callable(getattr(type(trader), 'prepare_close_retry', None)):
                return trader.prepare_close_retry(position.symbol, side, size)
            return trader.position_snapshot(position.symbol), None
        future = self.pool.submit(copy_context().run, read)
        while not future.done():
            yield CloseWait((future,))
        snapshot, proof = future.result()
        if proof is not None:
            self.proofs[name] = (self.token(position, name, side, size), proof)
        return snapshot

    def take_proof(self, position, leg):
        cached = self.proofs.pop(leg[0], None)
        return cached[1] if cached and cached[0] == self.token(position, leg[0], leg[2], leg[3]) else None

    def peek_proof(self, position, leg):
        cached = self.proofs.get(leg[0])
        return cached[1] if cached and cached[0] == self.token(position, leg[0], leg[2], leg[3]) else None

    def take_quote(self, position, leg):
        name, trader, side, size = leg
        cached = self.quotes.pop(name, None)
        if cached is None or cached[0] != self.token(position, name, side, size):
            return None
        return cached[1]

    @staticmethod
    def resolve_quote(pending, symbol, size):
        if pending is None:
            return None
        try:
            quote = entry_result(pending)
            fresh_quote(quote, symbol, size)
            age = age_seconds(quote['updated_at'])
            if age is not None and 0 <= age <= 2:
                return quote
        except Exception:
            # Optional overlap is not authorization. The normal close method
            # obtains another quote if this read failed or became stale.
            pass
        return None

    def quote(self, position, leg):
        return self.resolve_quote(self.take_quote(position, leg), position.symbol, leg[3])


class CloseExecutionMixin:
    def _close_profit_read_steps(self, position, reader, retry_reads):
        # The coordinator may reconcile accounting while this read is in
        # flight. Never mix an old fee/size with a new position or authorize
        # a close from a result whose inputs changed before it was consumed.
        snapshot = deepcopy(position)
        # Only an actual exit candidate prepares accounts. These are the same
        # complete checks normally done in place_order, overlapped with quotes.
        prepared = []
        if not any(position.close_attempts.values()):
            prepared = [leg for leg in self._close_legs(position)
                        if callable(getattr(type(leg[1]), 'prepare_close_retry', None))]
            for leg in prepared:
                retry_reads.start(position, leg, reuse_account=True)
        estimate = (yield from retry_reads.read_steps(reader, snapshot)) if self.parallel_discovery else reader(snapshot)
        if self.halted_reason or position != snapshot:
            raise PositionReadUnavailable('持仓或开仓费用已变化，等待重新核验净盈利')
        profitable = self._grid_profit_ok(estimate) if position.grid_cycle_id else self._single_profit_ok(estimate)
        if profitable:
            yield from self._verify_close_accounts_steps(position, prepared, retry_reads,
                                                         prepare_quotes=False, require_proof=True)
            if self.halted_reason or position != snapshot:
                raise PositionReadUnavailable('持仓或开仓费用已变化，等待重新核验净盈利')
            estimate['position_fingerprint'] = self._exit_fingerprint(position)
        return estimate

    @for_position
    def _close_legs(self, position):
        legs = []
        for name, trader, side in (
                ('variational', self.variational_trader, position.variational_side),
                ('lighter', self.lighter_trader, position.lighter_side)):
            size = float(getattr(position, name + '_size'))
            if not math.isfinite(size) or size < 0:
                raise ValueError('本地剩余持仓数量无效，需核对账户')
            if size > 1e-12:
                legs.append((name, trader, side, size))
        return legs

    def _verify_close_retry(self, position, legs, retry_reads=None, *, prepare_quotes=True):
        return finish_close(self._verify_close_retry_steps(position, legs, retry_reads,
                            prepare_quotes=prepare_quotes))

    def _verify_close_retry_steps(self, position, legs, retry_reads=None, *, prepare_quotes=True):
        """Require terminal evidence and a matching fresh account before retry."""
        # Validate every terminal/attempt limit before starting any account GET.
        for name, trader, side, size in legs:
            previous = position.close_order_results.get(name, {})
            if previous.get('confirmed') is not True or previous.get('status') not in (
                    'filled', 'partial', 'canceled', 'rejected'):
                raise ValueError('上一笔平仓终态未确认，禁止重发')
            if position.close_attempts.get(name, 0) >= 1 + self.single_leg_recovery_max_attempts:
                raise ValueError('平仓重试次数已达上限，需核对账户')
            reader = getattr(trader, 'position_snapshot', None)
            if not callable(reader):
                raise ValueError('缺少账户持仓核验，禁止平仓重试')
        if retry_reads is None:
            with CloseRetryReads() as reads:
                return (yield from self._verify_close_retry_steps(
                    position, legs, reads, prepare_quotes=prepare_quotes))
        yield from self._verify_close_accounts_steps(position, legs, retry_reads,
                                                      prepare_quotes=prepare_quotes)

    def _verify_close_accounts_steps(self, position, legs, retry_reads, *, prepare_quotes=True,
                                    require_proof=False):
        for leg in legs:
            retry_reads.start(position, leg, quote=prepare_quotes)
        for name, trader, side, size in legs:
            leg = (name, trader, side, size)
            snapshot = yield from retry_reads.snapshot_steps(position, leg, refresh_stale=not require_proof)
            qty = float(snapshot['qty'])
            if not math.isfinite(qty) or qty < 0:
                raise ValueError('账户持仓数量无效')
            if snapshot.get('fetched_at') and (age_seconds(snapshot['fetched_at']) is None or
                                              not 0 <= age_seconds(snapshot['fetched_at']) <= 5):
                raise ValueError('账户持仓核验已过期')
            peers = [p for p in self.positions if p.symbol == position.symbol and p.status != 'closed']
            if position not in peers:
                peers.append(position)
            # Local leg names describe a route slot, not an account. A peer
            # may use this same adapter in its opposite slot, or another pair
            # may use a completely different account in the same named slot.
            exposures = []
            for peer in peers:
                for slot, adapter in zip(('variational', 'lighter'), self.position_traders(peer)):
                    if adapter is trader:
                        exposures.append((float(getattr(peer, slot + '_size')),
                                          getattr(peer, slot + '_side')))
            sizes = [amount for amount, _ in exposures]
            if any(not math.isfinite(value) or value < 0 for value in sizes):
                raise ValueError('本地剩余持仓数量无效，需核对账户')
            expected = sum(sizes)
            if any(amount > 1e-12 and self._snapshot_side(peer_side) != self._snapshot_side(side)
                   for amount, peer_side in exposures):
                raise ValueError('同市场持仓方向不一致')
            if (abs(qty - expected) > max(1e-8, expected * 1e-6) or
                    self._snapshot_side(snapshot.get('side')) != self._snapshot_side(side)):
                raise ValueError('账户持仓与剩余敞口不符，需核对手动成交')
            if require_proof:
                proof = retry_reads.peek_proof(position, leg)
                close_side = 'sell' if direction(side) == 'buy' else 'buy'
                if proof is None or not proof.current(trader, position.symbol, size, close_side):
                    raise PositionReadUnavailable('双平账户核验已变化或过期，等待重新准备')
                retry_reads.required.add(name)

    def _parallel_close_batch(self, position, legs, grid_plan=None, retry_reads=None):
        for event in self._parallel_close_steps(position, legs, grid_plan, retry_reads):
            if isinstance(event, CloseWait):
                for _ in monitored_completed(event.futures):
                    break
            else:
                yield event

    def _parallel_close_steps(self, position, legs, grid_plan=None, retry_reads=None):
        # Consume proof-bound read results before changing attempt/client ids.
        retry_quotes = {leg[0]: retry_reads.take_quote(position, leg) for leg in legs
                        if retry_reads is not None and not grid_plan}
        retry_proofs = {leg[0]: retry_reads.take_proof(position, leg) for leg in legs
                        if retry_reads is not None}
        jobs = []
        for name, trader, side, size in legs:
            attempt = position.close_attempts.get(name, 0) + 1
            client_id = self._close_client_order_id(position, name)
            position.close_attempts[name] = attempt
            position.close_order_results[name] = dict(
                confirmed=False, status='submitting', client_order_id=client_id,
                requested_size=size, attempt=attempt)
            jobs.append((name, trader, side, size, client_id, attempt))
        self._save()  # Persist every intent before any thread can submit.
        self.history.append('close_batch_started', symbol=position.symbol, position_id=position.id,
                            **(dict(unwind_preparation_ms=round((time.monotonic() - retry_reads.initial_started) * 1000, 3),
                                   unwind_account_read_ms=max(retry_reads.account_read_ms.values(), default=None),
                                   unwind_read_resume_ms=max(retry_reads.account_resume_ms.values(), default=None))
                               if retry_reads is not None and retry_reads.initial_started is not None else {}),
                            reason='平仓腿并发只减仓；分别核对终态与实际成交量')
        if grid_plan:
            try:
                # Reprice AFTER required coordinator disk writes. Both legs
                # use one approved plan; workers never reprice independently.
                grid_plan = self._refresh_profit_close_estimate(position, grid_plan)
                profitable = self._grid_profit_ok(grid_plan) if position.grid_cycle_id else self._single_profit_ok(grid_plan)
                if not profitable:
                    raise PositionReadUnavailable('最新双腿报价的净盈利未达原平仓门槛')
                grid_plan = self._allocate_exit_profit_room(grid_plan)
                for name, trader, side, size in legs:
                    fresh_quote(grid_plan['legs'][name]['quote'], position.symbol, size)
                    proof = retry_proofs.get(name)
                    if proof is not None or retry_reads and name in retry_reads.required:
                        if proof is None or not proof.current(trader, position.symbol, size, grid_plan['legs'][name]['side']):
                            raise PositionReadUnavailable('双平账户核验已变化或过期，等待重新准备')
            except Exception as exc:
                self._defer_profit_exit(position, str(exc), grid_plan)
                # No transport was launched. Persist explicit zero-fill local
                # receipts so these intents never become ambiguous on restart.
                for job in jobs:
                    yield job, dict(confirmed=True, status='rejected', filled_size=0,
                                    submitted=False, error=str(exc)), None
                return
            self._record_close_diagnostic(position, position.close_reason, grid_plan, allowed=True)

        def submit(job):
            name, trader, side, size, client_id, attempt = job
            if grid_plan:
                from src.execution.account_evidence import close_account_evidence
                plan = grid_plan['legs'][name]
                proof = retry_proofs.get(name)
                with close_account_evidence(proof, required=proof is not None):
                    return trader.place_order(position.symbol, plan['side'], size,
                        price=plan['reference_price'], slippage_bps=plan['slippage_bps'],
                        quote=plan['quote'], reduce_only=True, client_order_id=client_id)
            # Resolve each leg in its own transport worker: a slow peer quote
            # must not hold the other verified residual leg before sending.
            quote = CloseRetryReads.resolve_quote(retry_quotes.get(name), position.symbol, size)
            proof = retry_proofs.get(name)
            if proof is not None:
                return trader.close_position_from_proof(position.symbol, side, size,
                    client_order_id=client_id, proof=proof, quote=quote,
                    reduce_only=True, slippage_bps=self.slippage_tolerance)
            close_from_quote = getattr(trader, 'close_position_from_quote', None)
            if quote is not None and callable(close_from_quote):
                return close_from_quote(position.symbol, side, size, client_order_id=client_id,
                    quote=quote, reduce_only=True, slippage_bps=self.slippage_tolerance)
            if quote is not None and callable(getattr(trader, 'place_order', None)):
                close_side = 'sell' if direction(side) == 'buy' else 'buy'
                return trader.place_order(position.symbol, close_side, size,
                    price=quote['bid' if close_side == 'sell' else 'ask'],
                    slippage_bps=self.slippage_tolerance, quote=quote,
                    reduce_only=True, client_order_id=client_id)
            return trader.close_position(position.symbol, side, size=size,
                reduce_only=True, client_order_id=client_id, slippage_bps=self.slippage_tolerance)

        with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
            futures = {pool.submit(copy_context().run, submit, job): job for job in jobs}
            pending = set(futures)
            while pending:
                completed = [future for future in pending if future.done()]
                if not completed:
                    yield CloseWait(tuple(pending))
                    continue
                future = completed[0]
                pending.remove(future)
                job = futures[future]
                try:
                    receipt, error = future.result(), None
                except Exception as exc:
                    receipt, error = None, exc
                yield job, receipt, error
                # The coordinator has applied and persisted this receipt by
                # the time the generator resumes. Start required remainder
                # reads before the coordinator's retry-validation stage.
                if retry_reads is not None:
                    has_fills = self._exit_has_fills(position)
                    waiting = any(not peer.done() for peer in futures)
                    for name, trader, side, _, _, _ in jobs:
                        remaining = getattr(position, name + '_size')
                        previous = position.close_order_results.get(name, {})
                        if (remaining > 1e-12 and (waiting or has_fills)
                                and previous.get('confirmed') is True
                                and previous.get('status') in ('filled', 'partial', 'canceled', 'rejected')
                                and position.close_attempts.get(name, 0) < 1 + self.single_leg_recovery_max_attempts):
                            # Quotes are only prefetched after an actual fill
                            # commits this group to residual recovery.
                            retry_reads.start(position, (name, trader, side, remaining), quote=has_fills)

    @for_position
    def _apply_close_receipt(self, position, name, side, requested, receipt):
        filled = self._fill(receipt, requested)
        order_id = receipt.get('order_id')
        previous_ids = position.close_receipt_order_ids.setdefault(name, [])
        if order_id and order_id in previous_ids:
            raise ValueError('重复平仓回执，禁止重复扣减持仓')
        trader = self.variational_trader if name == 'variational' else self.lighter_trader
        self.close_liquidity.record(self._venue_name(trader, name), position.symbol,
                                    'sell' if direction(side) == 'buy' else 'buy', receipt, requested)
        self._record_receipt('close_receipt', position, self._venue_name(
            self.variational_trader if name == 'variational' else self.lighter_trader, name), receipt)
        if order_id and filled:
            previous_ids.append(order_id)
        position.close_order_results[name].update({key: receipt.get(key) for key in (
            'confirmed', 'status', 'filled_size', 'average_price', 'order_id', 'submitted', 'platform_status')})
        setattr(position, name + '_size', max(0, requested - filled))
        if filled:
            already_closed = max(0, float(getattr(position, 'entry_size_' + name) or requested) - requested)
            previous_price = getattr(position, 'close_price_' + name)
            average = float(receipt['average_price'])
            if already_closed and previous_price is not None:
                average = (already_closed * previous_price + filled * average) / (already_closed + filled)
            elif already_closed:
                average = None  # Missing earlier fill evidence remains unknown.
            setattr(position, 'close_price_' + name, average)
            entry = getattr(position, 'entry_price_' + name)
            sign = 1 if side in ('long', 'buy') else -1
            try:
                fees = float(receipt['fees_usdc'])
                if not math.isfinite(fees):
                    raise ValueError('费用缺失')
            except (ValueError, TypeError, KeyError):
                position.accounting_pending = True
                if name not in position.pending_fee_venues:
                    position.pending_fee_venues.append(name)
            else:
                leg_pnl = sign * (float(receipt['average_price']) - entry) * filled - fees
                self.daily_pnl += leg_pnl
                position.realized_pnl_usdc = (position.realized_pnl_usdc or 0.0) + leg_pnl
                try:
                    funding = float(receipt['funding_usdc'])
                    if not math.isfinite(funding):
                        raise ValueError('资金费缺失')
                except (ValueError, TypeError, KeyError):
                    if name not in position.pending_funding_venues:
                        position.pending_funding_venues.append(name)
                    if self.config.get('funding_accounting_mode') != 'defer_settlement':
                        position.accounting_pending = True
                else:
                    self.daily_pnl += funding
                    position.realized_pnl_usdc = (position.realized_pnl_usdc or 0.0) + funding
                    if position.grid_cycle_id:
                        position.funding_settlements[name] = {
                            'funding_usdc': funding, 'complete': True, 'allocation': 'order_receipt'}
        self._save()
        return filled
