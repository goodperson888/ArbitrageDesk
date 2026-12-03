"""Offline barriers for whole-pair account preparation and final WS repricing."""
import json
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from src.common.market_data import utc_now
from src.execution.account_evidence import AccountEvidence, consume_close_evidence
from src.execution.orders import direction
from src.lighter.execution import LighterExecutionAdapter
from src.strategy.arbitrage_strategy import ArbitrageStrategy, Position
from test_spread_grid import GridTrader


class PreparedTrader(GridTrader):
    def __init__(self, venue, exposure):
        super().__init__(100, venue)
        self.exposure = exposure
        self.verified_fee_bps = 0
        self.revision = self.prepared = self.reused = 0
        self.before_read = self.on_submit = None
        self.book = self.reference = None
        self.sent = []

    def account_snapshot_identity(self):
        return self.venue, id(self)

    def account_snapshot_revision(self):
        return self.revision

    def prepare_close_retry(self, symbol, side, size, *, reuse_account=False):
        self.prepared += 1
        assert reuse_account
        close_side = 'sell' if direction(side) == 'buy' else 'buy'
        proof = AccountEvidence(self, symbol, size, close_side)
        if self.before_read:
            self.before_read(proof)
        return self.position_snapshot(symbol), proof

    def cached_sizing_book(self, symbol, quantity):
        return self.book

    def cached_reference_quote(self, symbol):
        return self.reference

    def quote_from_sizing_book(self, symbol, quantity, book):
        return LighterExecutionAdapter.quote_from_sizing_book(self, symbol, quantity, book)

    def place_order(self, symbol, side, size, **kwargs):
        try:
            if consume_close_evidence(self, symbol, size, direction(side)):
                self.reused += 1
            else:
                self.validate_order(symbol, size, reduce_only=True, side=side)
        except ValueError as exc:
            return dict(confirmed=True, status='rejected', filled_size=0,
                        submitted=False, error=str(exc))
        self.sent.append(dict(symbol=symbol, side=side, size=size, **kwargs))
        if self.on_submit:
            self.on_submit()
        return super().place_order(symbol, side, size, **kwargs)


def book(price, size=100):
    return dict(fetched_at=utc_now(), source='fixture_websocket',
                bids=[dict(price=price, size=size)], asks=[dict(price=price, size=size)])


class ProfitClosePreparationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.a, self.b = PreparedTrader('lighter', -1), PreparedTrader('arcus', 1)
        self.path = Path(self.tmp.name) / 'state.json'
        self.s = ArbitrageStrategy(dict(mode='live', state_path=str(self.path),
            funding_accounting_mode='defer_settlement',
            risk=dict(slippage_tolerance=10, execution_price_movement_bps=2),
            close_policy=dict(mode='convergence', max_hold_seconds=3600)), self.a, self.b)
        self.p = Position('SUI', 'short', 'buy', 1, 1, 100.2, 100, datetime.now(),
            status='open', entry_size_variational=1, entry_size_lighter=1,
            variational_venue='lighter', lighter_venue='arcus', entry_fees_usdc=.01)
        self.s.positions.append(self.p)
        from src.api_v2.center_statistics import close_service
        self.addCleanup(close_service, self.s.market_history)
        self.addCleanup(self.s.close_diagnostics.writer.flush, 1)

    def change_after_quotes(self, change, *, parallel=False):
        ready = threading.Event()
        reader = '_grid_exit_estimate' if self.p.grid_cycle_id else '_single_exit_estimate'
        original = getattr(self.s, reader)
        def estimate(position):
            result = original(position)
            ready.set()
            return result
        def prepare(proof):
            self.assertTrue(ready.wait(1), 'quote preparation must overlap the account read')
            self.assertEqual(self.a.sent + self.b.sent, [])
            change(proof)
        self.b.before_read = prepare
        self.s.parallel_discovery = parallel
        with patch.object(self.s, reader, side_effect=estimate):
            return self.s.close_position(self.p, '网格逐层净收益退出' if self.p.grid_cycle_id else '价差收敛')

    def assert_deferred(self):
        self.assertEqual(self.a.sent + self.b.sent, [])
        self.assertEqual(self.p.status, 'open')
        self.assertIsNone(self.p.close_started_time)
        self.assertIsNone(self.s.halted_reason)
        self.assertEqual(self.p.close_attempts, {})

    def assert_concurrent_preparation(self, parallel):
        barrier = threading.Barrier(2)
        quotes_started = threading.Event()
        accounts_started = threading.Barrier(3)
        original = self.s._single_exit_estimate
        def prepare(proof):
            accounts_started.wait(1)
            self.assertTrue(quotes_started.wait(1))
        def estimate(position):
            accounts_started.wait(1)
            result = original(position)
            quotes_started.set()
            return result
        def submitting():
            saved = json.loads(self.path.read_text())['positions'][0]
            self.assertEqual(set(saved['close_order_results']), {'variational', 'lighter'})
            self.assertTrue(all(row['status'] == 'submitting' for row in saved['close_order_results'].values()))
            self.assertEqual((self.a.prepared, self.b.prepared), (1, 1))
            barrier.wait(1)
        self.a.before_read = self.b.before_read = prepare
        self.a.on_submit = self.b.on_submit = submitting
        self.s.parallel_discovery = parallel
        with patch.object(self.s, '_single_exit_estimate', side_effect=estimate):
            self.assertTrue(self.s.close_position(self.p, '价差收敛'))
        self.assertEqual((self.a.reused, self.b.reused), (1, 1))
        self.assertEqual((self.a.reads, self.b.reads), (0, 0))

    def test_both_accounts_overlap_quotes_and_both_intents_precede_concurrent_sends(self):
        self.assert_concurrent_preparation(False)

    def test_cooperative_close_keeps_the_same_account_and_transport_barriers(self):
        self.assert_concurrent_preparation(True)

    def test_price_deterioration_during_accounts_defers_both_without_extra_quote_reads(self):
        self.assertFalse(self.change_after_quotes(lambda _: setattr(self.b, 'book', book(99))))
        self.assert_deferred()
        self.assertEqual((self.a.quote_reads, self.b.quote_reads), (1, 1))
        self.assertEqual((self.a.prepared, self.b.prepared), (1, 1))

    def test_profitable_latest_books_recompute_both_limits_without_network_or_funding_reads(self):
        def change(_):
            self.a.book, self.b.book = book(99.98), book(100.02)
        with patch.object(self.a, 'reconcile_funding', wraps=self.a.reconcile_funding) as a_funding, \
                patch.object(self.b, 'reconcile_funding', wraps=self.b.reconcile_funding) as b_funding, \
                patch.object(self.a, 'get_sizing_book', side_effect=AssertionError('extra depth REST')), \
                patch.object(self.b, 'get_sizing_book', side_effect=AssertionError('extra depth REST')), \
                patch.object(self.s, '_record_close_diagnostic') as diagnostic:
            def before_send():
                self.assertEqual((a_funding.call_count, b_funding.call_count), (1, 1))
            self.a.on_submit = self.b.on_submit = before_send
            self.assertTrue(self.change_after_quotes(change, parallel=True))
        # Existing final settlement reconciliation follows the filled pair.
        self.assertEqual((a_funding.call_count, b_funding.call_count), (2, 2))
        self.assertEqual((self.a.quote_reads, self.b.quote_reads), (1, 1))
        self.assertEqual(self.a.sent[0]['price'], 99.98)
        self.assertEqual(self.b.sent[0]['price'], 100.02)
        final = diagnostic.call_args.args[2]
        self.assertTrue(self.s._single_profit_ok(final))
        self.assertAlmostEqual(final['reference_net_pnl_usdc'], .23)
        for name, trader in (('variational', self.a), ('lighter', self.b)):
            self.assertEqual(final['legs'][name]['quote']['updated_at'], trader.book['fetched_at'])
            self.assertLessEqual(final['legs'][name]['slippage_bps'], 10)

    def test_frozen_profit_floor_is_retained_after_native_repricing(self):
        self.p.entry_target = {'channel': {'close_policy': {'min_profit_usdc': .14}}}
        with patch.object(self.s, '_record_close_diagnostic') as diagnostic:
            self.assertFalse(self.change_after_quotes(lambda _: setattr(self.a, 'book', book(100.02))))
        self.assert_deferred()
        final = diagnostic.call_args.args[2]
        self.assertEqual(final['exit_policy']['min_profit_usdc'], .14)
        self.assertGreater(final['net_pnl_usdc'], 0)
        self.assertLess(final['net_pnl_usdc'], .14)
        self.assertFalse(diagnostic.call_args.kwargs['allowed'])

    def test_reverse_position_reprices_the_correct_buy_and_sell_sides(self):
        self.a.exposure, self.b.exposure = 1, -1
        self.p.variational_side, self.p.lighter_side = 'long', 'short'
        self.p.entry_price_variational, self.p.entry_price_lighter = 100, 100.2
        def change(_):
            self.a.book, self.b.book = book(100.02), book(99.98)
        self.assertTrue(self.change_after_quotes(change))
        self.assertEqual((self.a.sent[0]['side'], self.a.sent[0]['price']), ('sell', 100.02))
        self.assertEqual((self.b.sent[0]['side'], self.b.sent[0]['price']), ('buy', 99.98))

    def test_grid_profit_exit_also_defers_both_when_latest_prices_worsen(self):
        self.p.grid_cycle_id = 'fixture-cycle'
        self.assertFalse(self.change_after_quotes(lambda _: setattr(self.b, 'book', book(99))))
        self.assert_deferred()

    def test_newer_bbo_without_sized_depth_cannot_use_superseded_quote(self):
        def change(_):
            self.b.reference = dict(bid=99, ask=99.1, updated_at=utc_now())
        self.assertFalse(self.change_after_quotes(change))
        self.assert_deferred()

    def test_newer_insufficient_depth_defers_both_without_a_rest_fallback(self):
        self.assertFalse(self.change_after_quotes(lambda _: setattr(self.b, 'book', book(100, size=.1))))
        self.assert_deferred()

    def test_old_native_book_cannot_replace_the_newer_approved_quote(self):
        def change(_):
            self.b.book = dict(book(99), fetched_at=(datetime.now(timezone.utc)-timedelta(seconds=1)).isoformat())
        self.assertTrue(self.change_after_quotes(change))
        self.assertEqual(self.b.sent[0]['price'], 100)

    def test_account_revision_change_while_waiting_for_peer_sends_neither(self):
        self.assertFalse(self.change_after_quotes(lambda _: setattr(self.a, 'revision', 1)))
        self.assert_deferred()

    def test_expired_complete_check_defers_instead_of_refreshing_the_account_again(self):
        self.assertFalse(self.change_after_quotes(lambda proof: setattr(proof, 'deadline', 0)))
        self.assert_deferred()
        self.assertEqual((self.a.prepared, self.b.prepared), (1, 1))
        self.assertEqual((self.a.reads, self.b.reads), (0, 0))

    def test_wrong_account_quantity_prevents_both_transports(self):
        self.assertFalse(self.change_after_quotes(lambda _: setattr(self.b, 'exposure', 2)))
        self.assert_deferred()

    def test_account_read_failure_is_a_retryable_profit_wait(self):
        def fail(_):
            raise TimeoutError('fixture account read')
        self.assertFalse(self.change_after_quotes(fail))
        self.assert_deferred()

    def change_during_intent_checkpoint(self, change):
        original = self.s._save
        changed = False
        def save():
            nonlocal changed
            original()
            if not changed and self.p.close_order_results:
                changed = True
                change()
        with patch.object(self.s, '_save', side_effect=save):
            self.assertFalse(self.s.close_position(self.p, '价差收敛'))
        self.assertTrue(changed)
        self.assert_deferred()
        self.assertTrue(all(row['confirmed'] and row['submitted'] is False
                            for row in self.p.close_order_results.values()))

    def test_price_move_during_durable_checkpoint_is_seen_before_either_send(self):
        self.change_during_intent_checkpoint(lambda: setattr(self.b, 'book', book(99)))

    def test_account_change_during_durable_checkpoint_prevents_both_transports(self):
        self.change_during_intent_checkpoint(lambda: setattr(self.a, 'revision', 1))
        self.assertEqual((self.a.reads, self.b.reads), (0, 0))

    def test_unknown_previous_receipt_does_not_prefetch_or_resend(self):
        self.p.close_attempts = {'variational': 1, 'lighter': 1}
        self.p.close_order_results = {name: dict(confirmed=False, status='unknown')
                                     for name in ('variational', 'lighter')}
        self.assertFalse(self.s.close_position(self.p, '价差收敛'))
        self.assertEqual((self.a.prepared, self.b.prepared), (0, 0))
        self.assertEqual(self.a.sent + self.b.sent, [])
        self.assertEqual(self.p.status, 'reconcile_required')


if __name__ == '__main__':
    unittest.main()
