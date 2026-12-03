"""Conservative, executable profit gates for discretionary single-pair exits."""
import math
import time
import uuid
from copy import deepcopy
from datetime import datetime
from contextlib import contextmanager

from src.common.market_data import age_seconds
from src.execution.position_monitor import PositionReadUnavailable
from src.execution.orders import fresh_quote, SubmissionWindowExpired
from src.common.market_data import utc_now
from src.execution.close_diagnostics import quote_snapshot
from src.strategy.position_routes import for_position
from src.execution.funding_cache import funding_entry, usable_funding
from src.execution.exit_limits import allocate_close_profit


NORMAL_EXIT_REASONS = frozenset(('价差收敛', '盈利条件', '价差收敛且达到盈利'))


class ProfitExitMixin:
    def _refresh_profit_close_estimate(self, position, estimate):
        """Reprice the entire pair from newer memory depth, never from REST."""
        if estimate.get('position_fingerprint', self._exit_fingerprint(position)) != self._exit_fingerprint(position):
            raise PositionReadUnavailable('持仓或开仓费用已变化，等待重新核验净盈利')
        quotes, changed = [], False
        for name, trader in zip(('variational', 'lighter'), self.position_traders(position)):
            quote = estimate['legs'][name]['quote']
            size = getattr(position, name + '_size')
            cached = getattr(type(trader), 'cached_sizing_book', None)
            build = getattr(type(trader), 'quote_from_sizing_book', None)
            book = cached(trader, position.symbol, size) if callable(cached) and callable(build) else None
            book_age = age_seconds(book.get('fetched_at')) if isinstance(book, dict) else None
            old_age = age_seconds(quote.get('updated_at'))
            if book_age is not None and 0 <= book_age <= 2 and (old_age is None or book_age <= old_age):
                newer = build(trader, position.symbol, size, book)
                fresh_quote(newer, position.symbol, size)
                # Fee/size/price changes at the same timestamp count too.
                if any(newer.get(key) != quote.get(key) for key in (
                        'updated_at', 'bid', 'ask', 'bid_vwap', 'ask_vwap', 'fee_bps', 'sizing_book')):
                    quote, changed = newer, True
            elif callable(cached) and callable(build):
                reference = getattr(type(trader), 'cached_reference_quote', None)
                latest = reference(trader, position.symbol) if callable(reference) else None
                age = age_seconds(latest.get('updated_at')) if isinstance(latest, dict) else None
                if (age is not None and 0 <= age <= 2 and (old_age is None or age < old_age)
                        and latest.get('updated_at') != quote.get('updated_at')):
                    # A newer BBO that cannot cover this quantity must not
                    # authorize the pair using a superseded deeper quote.
                    raise PositionReadUnavailable('最新盘口无法覆盖本次数量，等待足量双腿报价')
            quotes.append(quote)
        if changed:
            funding = self._single_exit_funding(position, allow_refresh=False)
            refreshed = self._executable_exit_estimate(position, funding_by_leg=funding,
                                                       record_stages=False, quotes=quotes)
            if refreshed is None:
                raise PositionReadUnavailable('最新双腿盘口、费率或执行预算无法核验')
            refreshed['position_fingerprint'] = self._exit_fingerprint(position)
            if 'exit_policy' in estimate:
                refreshed['exit_policy'] = deepcopy(estimate['exit_policy'])
            estimate = refreshed
        if not position.grid_cycle_id:
            self._validate_single_exit_plan(position, estimate)
            if changed:
                self._pin_exit_quote_window(estimate)
        return estimate

    def _allocate_exit_profit_room(self, estimate):
        """Final submit only: preserve signal estimates and the same profit floor."""
        plan = deepcopy(estimate)
        policy = plan.get('exit_policy', {})
        minimum_bps = policy.get('min_profit_bps', self.close_min_profit_bps)
        minimum = (policy.get('min_profit_usdc', self.close_min_profit_usdc)
                   + policy.get('cost_reserve_usdc', self.close_cost_reserve_usdc))
        legs = plan['legs']
        notional = sum(leg['bound'] * float(leg['quote']['size']) for leg in legs.values())
        margin = plan['net_pnl_usdc'] - max(minimum, minimum_bps * notional / 10000)
        before = {name: leg['bound'] for name, leg in legs.items()}
        allocate_close_profit(legs, self.slippage_tolerance, margin, minimum_bps)
        for name, leg in legs.items():
            delta = (leg['bound'] - before[name]) * float(leg['quote']['size'])
            fee = delta * leg['fee_bps'] / 10000
            plan['net_pnl_usdc'] += delta * (1 if leg['side'] == 'sell' else -1) - fee
            plan['closing_fee_usdc'] += fee
        notional = sum(leg['bound'] * float(leg['quote']['size']) for leg in legs.values())
        plan['net_pnl_bps'] = plan['net_pnl_usdc'] / max(notional, 1e-12) * 10000
        plan['movement_cost_usdc'] = plan['reference_net_pnl_usdc'] - plan['net_pnl_usdc']
        # Rounding or a malformed floor must never convert an allowed plan
        # to an unprofitable order, nor silently tighten the entry strategy.
        return plan if self._single_profit_ok(plan) else estimate

    @contextmanager
    def _exit_funding_guard(self, allow_wait):
        acquired = self._exit_funding_lock.acquire(blocking=allow_wait)
        if not acquired:
            raise PositionReadUnavailable('资金费快照正在后台更新；本次不等待网络读取')
        try:
            yield
        finally:
            self._exit_funding_lock.release()

    @staticmethod
    def _exit_has_fills(position):
        return any(float(row.get('filled_size') or 0) > 0
                   for row in position.close_order_results.values()) or any(
            getattr(position, 'entry_size_' + leg) > getattr(position, leg + '_size') + 1e-12
            for leg in ('variational', 'lighter'))

    def _defer_profit_exit(self, position, reason, estimate=None):
        self._record_close_diagnostic(position, reason, estimate, allowed=False)
        if self.position_monitor:
            self.position_monitor.checked(position, error=PositionReadUnavailable(reason))

    def _capture_close_signal(self, position, reason, observed_at, quotes, prices, **decision):
        """Memory only: freeze the exact reads already used by close_reason."""
        try:
            directional = self._directional_spread_bps(position, *prices)
            if position.entry_target:
                directional = self._target_convergence(position, quotes)[1]
            center = decision['center']
            self._close_signals[position.id] = dict(
                observed_at=observed_at, reason=reason, mode=self.close_mode,
                target_mode=(position.entry_target['target_mode'] if position.entry_target else self.close_target_mode),
                target_bps=position.entry_target['target_bps'] if position.entry_target else None,
                target_frozen_at=position.entry_target.get('frozen_at') if position.entry_target else None,
                edge_basis='target_return' if position.entry_target else 'opening_edge',
                effective_target=decision['effective_target'],
                basis=self.close_convergence_basis, tolerance_bps=self.close_convergence_bps,
                center_bps=center, center_samples=decision['stats'].get('samples'),
                center_window_seconds=(position.entry_target['window_seconds'] if position.entry_target else 7 * 86400),
                directional_spread_bps=directional,
                absolute_spread_bps=decision['current_spread_bps'],
                entry_spread_bps=decision['entry_spread_bps'], reduction_bps=decision['reduction_bps'],
                distance_to_center_bps=(abs(directional - float(center))
                                        if center is not None and directional is not None else None),
                convergence_ok=decision['convergence_ok'],
                legs={name: dict(quote_snapshot(quote), mid=price,
                    venue=self._venue_name(trader, name), position_side=getattr(position, name + '_side'),
                    size=getattr(position, name + '_size'))
                    for name, trader, quote, price in zip(('variational', 'lighter'),
                        (self.variational_trader, self.lighter_trader), quotes, prices)})
        except Exception:
            # Diagnostic failures must not suppress a valid trading decision.
            self._close_signals.pop(position.id, None)

    def _record_close_diagnostic(self, position, reason, estimate, allowed):
        """Bounded nonblocking enqueue; no platform read or disk access here."""
        try:
            estimate = estimate or {}
            check = dict(observed_at=utc_now(), allowed=allowed,
                net_pnl_usdc=estimate.get('net_pnl_usdc'), net_pnl_bps=estimate.get('net_pnl_bps'),
                reference_net_pnl_usdc=estimate.get('reference_net_pnl_usdc'),
                movement_cost_usdc=estimate.get('movement_cost_usdc'),
                closing_fee_usdc=estimate.get('closing_fee_usdc'),
                closing_fee_source=estimate.get('closing_fee_source'),
                entry_fees_usdc=position.entry_fees_usdc, funding_usdc=estimate.get('funding_usdc'),
                minimum_usdc=self.close_min_profit_usdc + self.close_cost_reserve_usdc,
                minimum_bps=self.close_min_profit_bps, legs={})
            if reason in ('最长持仓保护', '单笔亏损保护'):
                check.update(protective_exit=True,
                    held_seconds=(datetime.now() - position.open_time).total_seconds(),
                    max_hold_seconds=self.close_max_hold_seconds)
            for name, plan in estimate.get('legs', {}).items():
                check['legs'][name] = dict(quote_snapshot(plan['quote']),
                    venue=getattr(position, name + '_venue'), close_side=plan['side'],
                    size=plan['quote']['size'], reference_price=plan['reference_price'],
                    bound=plan['bound'], slippage_bps=plan['slippage_bps'])
            self.close_diagnostics.record(decision_id=uuid.uuid4().hex,
                position_id=position.id, execution_id=position.execution_id, symbol=position.symbol,
                reason=reason, trigger=self._close_signals.pop(position.id, None), pre_submit=check)
        except Exception:
            pass

    def _record_profit_wait(self, position, reason, estimate=None):
        """Rate-limited memory enqueue; optional diagnostics never block exits."""
        recent = getattr(self, '_profit_wait_recorded', {})
        key = (position.id, reason)
        now = time.monotonic()
        if now - recent.get(key, -10) < 5:
            self._close_signals.pop(position.id, None)
            return
        recent[key] = now
        self._profit_wait_recorded = {k: v for k, v in recent.items() if now - v < 60}
        self._record_close_diagnostic(position, reason, estimate, allowed=False)

    @staticmethod
    def _exit_fingerprint(position):
        return (position.id, position.variational_size, position.lighter_size,
                position.variational_side, position.lighter_side,
                position.entry_price_variational, position.entry_price_lighter,
                position.entry_fees_usdc, tuple(position.pending_fee_venues),
                position.variational_venue, position.lighter_venue)

    def _single_exit_funding(self, position, *, allow_refresh=True):
        """Bound private settlement reads independently from frequent WS quotes.

        Complete funding is refreshed in the background every 30 seconds;
        observation expiry and known settlement boundaries remain enforced.
        Funding is fetched before quotes so slow settlement reads cannot renew
        an old executable book's timestamp.
        """
        result = {}
        traders = (('variational', self.variational_trader), ('lighter', self.lighter_trader))
        if allow_refresh:
            self._exit_funding_reads.request([
                funding_entry(trader, position, leg) for leg, trader in traders],
                wait_seconds=.35 if self.position_monitor is None else 0)
        with self._exit_funding_guard(allow_refresh):
            for leg, trader in traders:
                key = (id(trader), position.symbol, position.open_time.isoformat())
                cached = self._exit_funding_cache.get(key)
                if not usable_funding(cached, time.monotonic()):
                    raise PositionReadUnavailable('资金费快照待后台更新；本次不阻塞平仓发送')
                settlement, observed = cached[1], cached[2]
                if (not isinstance(settlement, dict) or settlement.get('complete') is not True
                        or isinstance(settlement.get('funding_usdc'), bool)
                        or settlement.get('_generation', (None, 0))[0] not in
                           (None, funding_entry(trader, position, leg)[4])):
                    raise PositionReadUnavailable('净盈利检查等待完整资金费记录')
                if getattr(position, 'grid_cycle_id', None):
                    settlement = self._allocate_layer_funding(settlement, position, leg)
                    if not settlement or settlement.get('complete') is not True:
                        raise PositionReadUnavailable('净盈利检查等待完整资金费记录')
                try:
                    amount = float(settlement['funding_usdc'])
                except (KeyError, TypeError, ValueError):
                    raise PositionReadUnavailable('净盈利检查等待完整资金费记录')
                if not math.isfinite(amount):
                    raise PositionReadUnavailable('资金费金额无效，暂不主动平仓')
                result[leg] = amount
            while len(self._exit_funding_cache) > 128:
                oldest = min(self._exit_funding_cache, key=lambda k:self._exit_funding_cache[k][0])
                self._exit_funding_cache.pop(oldest)
        return result

    def _single_monitor_exit_estimate(self, position):
        # Read-only monitoring needs no durable per-quote stage events. Order
        # intents, receipts and the final submission check keep their logging.
        return self._single_exit_estimate(position, record_stages=False)

    @for_position
    def _single_exit_estimate(self, position, *, record_stages=True):
        if (position.pending_fee_venues or isinstance(position.entry_fees_usdc, bool)
                or not math.isfinite(float(position.entry_fees_usdc))
                or position.entry_fees_usdc < 0):
            raise PositionReadUnavailable('净盈利检查等待已核验的开仓费用')
        funding = self._single_exit_funding(position, allow_refresh=(
            not record_stages or self.position_monitor is None))
        estimate = self._executable_exit_estimate(position, funding_by_leg=funding,
                                                 record_stages=record_stages)
        if estimate is None:
            raise PositionReadUnavailable('净盈利检查等待足量盘口、费率或执行预算')
        self._validate_single_exit_plan(position, estimate)
        # A later account check must not extend either quote beyond the
        # two-second execution window. Both transports enforce this deadline.
        self._pin_exit_quote_window(estimate)
        estimate['position_fingerprint'] = self._exit_fingerprint(position)
        if position.entry_target and position.entry_target.get('channel'):
            estimate['exit_policy'] = position.entry_target['channel'].get('close_policy',{})
        return estimate

    @staticmethod
    def _pin_exit_quote_window(estimate):
        remaining = min(2 - age_seconds(leg['quote']['updated_at']) for leg in estimate['legs'].values())
        deadline = time.monotonic() + max(0, remaining)
        for leg in estimate['legs'].values():
            leg['quote']['submit_deadline_monotonic'] = min(
                deadline, leg['quote']['submit_deadline_monotonic'])

    @staticmethod
    def _validate_single_exit_plan(position, estimate):
        legs = estimate.get('legs', {})
        if set(legs) != {'variational', 'lighter'}:
            raise PositionReadUnavailable('净盈利检查缺少双腿可成交报价')
        for name, leg in legs.items():
            try:
                fresh_quote(leg['quote'], position.symbol, getattr(position, name + '_size'))
            except SubmissionWindowExpired as exc:
                raise PositionReadUnavailable('平仓报价执行窗口已过期，等待新报价') from exc
            age = age_seconds(leg.get('quote', {}).get('updated_at'))
            if age is None or not 0 <= age <= 2:
                raise PositionReadUnavailable('平仓测算报价过期，等待重新核验净盈利')

    def _single_profit_ok(self, estimate):
        if not isinstance(estimate, dict):
            return False
        try:
            pnl, bps = float(estimate['net_pnl_usdc']), float(estimate['net_pnl_bps'])
            policy = estimate.get('exit_policy',{})
            minimum = policy.get('min_profit_usdc',self.close_min_profit_usdc) + policy.get('cost_reserve_usdc',self.close_cost_reserve_usdc)
            return (math.isfinite(pnl) and math.isfinite(bps) and pnl > 0
                    and pnl >= minimum and bps >= policy.get('min_profit_bps',self.close_min_profit_bps))
        except (KeyError, TypeError, ValueError):
            return False

    def _single_profit_estimate(self, position):
        monitor = self.position_monitor
        estimate = monitor.single_estimate(position) if monitor else self._single_exit_estimate(position)
        if estimate.get('position_fingerprint') != self._exit_fingerprint(position):
            raise PositionReadUnavailable('持仓或开仓费用已变化，等待重新核验净盈利')
        self._validate_single_exit_plan(position, estimate)
        return estimate
