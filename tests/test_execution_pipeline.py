"""Offline barriers exercise route isolation and entry/exit interleaving."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import test_multi_position_execution as fixtures
from src.execution.close_scheduler import CloseCoordinator
from src.execution.entry_scheduler import current_entry
from src.execution.history import TradeHistory


class PipelineTests(unittest.TestCase):
    setUp = fixtures.MultiPositionTests.setUp
    opportunity = fixtures.MultiPositionTests.opportunity
    enter = fixtures.MultiPositionTests.enter
    worker = fixtures.MultiPositionTests.worker

    def test_same_symbol_routes_prepare_independently_without_waiting_for_slow_peer(self):
        self.s.config['entry_policy'] = {'calculation_version': 2}
        self.assertTrue(self.s.parallel_preparation)
        worker = self.worker()
        worker.preparation_budget = .25
        entered, release = threading.Event(), threading.Event()
        seen = []
        def plan(op):
            seen.append((op.route_index, self.s.variational_trader.venue, self.s.lighter_trader.venue))
            if op.route_index == 0:
                entered.set()
                self.assertTrue(release.wait(2))
            return ({'direction': 'sell_variational', 'estimated_entry_edge_usdc': 1,
                     'net_edge_bps': 10}, {}, {}, 1)
        candidates = [self.opportunity('BTC', 0), self.opportunity('BTC', 2)]
        try:
            with worker._discovery_session(), patch.object(self.s, 'plan_entry', side_effect=plan), \
                    patch.object(self.s, 'reversion_recency_rank', return_value=0):
                first = worker._collect_prepared(candidates, set())
                self.assertTrue(entered.is_set())
                self.assertEqual(first['opportunity'].route_index, 2)
                self.assertFalse(release.is_set(), 'ready route waited for the slow route')
                release.set()
                worker._preparation_pending[('BTC', 0)][0].result(timeout=1)
                second = worker._collect_prepared(candidates, {('BTC', 2)})
                self.assertEqual(second['opportunity'].route_index, 0)
        finally:
            release.set()
        self.assertCountEqual(seen, [(0, 'lighter', 'lighter_rh'), (2, 'lighter_rh', 'arcus')])
        self.assertEqual((self.s.variational_trader.venue, self.s.lighter_trader.venue), ('lighter', 'lighter_rh'))
        self.assertFalse(self.a.sends + self.b.sends + self.c.sends)
        self.assertEqual(self.a.reads + self.b.reads + self.c.reads, 0)

    def test_confirmed_holding_closes_while_another_first_receipt_is_pending(self):
        held = self.enter('BTC', 0)
        self.assertEqual(self.s.reconcile_open_positions(0), 'ok')
        worker = self.worker()
        readers = self.s.position_traders(held)
        monitor = SimpleNamespace(poll=Mock(), publish_tick=Mock(), closing=Mock(),
                                  accounts=lambda symbol: tuple(t.position_snapshot(symbol) for t in readers))
        self.s.position_monitor = monitor
        waiting, closed = threading.Event(), threading.Event()
        guard, completed, writers = threading.Lock(), set(), []
        owner, save = threading.get_ident(), self.s._save
        original_entry = self.a.place_order
        def enter(symbol, *args, **kwargs):
            if symbol == 'ETH':
                waiting.set()
                self.assertTrue(closed.wait(2), 'holding close waited for the entry receipt')
            return original_entry(symbol, *args, **kwargs)
        def close(trader):
            original = trader.close_position
            def send(symbol, *args, **kwargs):
                self.assertTrue(waiting.is_set())
                self.assertIsNone(current_entry(), 'close inherited the other group entry task')
                result = original(symbol, *args, **kwargs)
                with guard:
                    completed.add(trader.venue)
                    if len(completed) == 2:
                        closed.set()
                return result
            return send
        def persist():
            writers.append(threading.get_ident())
            return save()
        with patch.object(self.a, 'place_order', side_effect=enter), \
                patch.object(self.a, 'close_position', side_effect=close(self.a)), \
                patch.object(self.b, 'close_position', side_effect=close(self.b)), \
                patch.object(self.s, '_save', side_effect=persist), \
                patch.object(self.s, 'close_reason', side_effect=lambda p: '手动双平' if p is held else None), \
                patch.object(worker, '_candidate_opportunities', return_value=[self.opportunity('ETH', 1)]), \
                worker._discovery_session():
            self.assertTrue(worker._attempt_candidates()[0])
            worker._close_candidates(self.s.positions, False)
        self.assertEqual(held.status, 'closed')
        self.assertEqual(self.s.positions[-1].status, 'open')
        self.assertEqual(self.s.positions[-1].variational_size, self.s.positions[-1].lighter_size)
        self.assertEqual(set(writers), {owner})
        self.assertFalse(self.c.closes)
        close_rows = [e for e in self.s.history.recent() if e['event'] == 'close_receipt']
        self.assertEqual(len(close_rows), 2)
        self.assertTrue(all(not e['detail'].get('execution_id') for e in close_rows))

    def test_slow_profit_recheck_yields_to_a_second_leg_and_still_rechecks_before_close(self):
        held = self.enter('BTC', 0)
        self.a.price, self.b.price = 101, 101
        quote_started, release = threading.Event(), threading.Event()
        coordinator = CloseCoordinator(self.s)
        owner, readers = threading.get_ident(), []
        estimate = self.s._single_exit_estimate
        def slow(position):
            readers.append(threading.get_ident())
            quote_started.set()
            self.assertTrue(release.wait(2), 'slow close quote blocked the entry hedge')
            return estimate(position)
        original = self.c.place_order
        def second(*args, **kwargs):
            self.assertTrue(quote_started.is_set())
            release.set()
            return original(*args, **kwargs)
        try:
            with patch.object(self.s, '_single_exit_estimate', side_effect=slow), \
                    patch.object(self.c, 'place_order', side_effect=second):
                coordinator.poll([(held, '盈利条件')])
                self.assertTrue(quote_started.wait(1))
                self.assertEqual(held.status, 'open')
                self.assertFalse(self.a.closes + self.b.closes)
                self.assertTrue(self.s.execute_arbitrage(self.opportunity('ETH', 1)))
                result = self.s.close_positions([], coordinator=coordinator)
                self.assertTrue(result[held.id])
        finally:
            release.set()
        self.assertNotIn(owner, readers)
        self.assertEqual(held.status, 'closed')
        self.assertEqual(self.s.positions[-1].status, 'open')

    def test_unverified_holding_cannot_start_an_urgent_close(self):
        held = self.enter('BTC')
        worker = self.worker()
        self.s.position_monitor = SimpleNamespace(poll=Mock(), publish_tick=Mock(), closing=Mock())
        with patch.object(self.s, 'close_reason', return_value='手动双平'):
            worker._monitor_during_entry_wait('ETH')
        self.assertFalse(worker._exit_in_progress())
        self.assertEqual(held.status, 'open')
        self.assertFalse(self.a.closes + self.b.closes)

    def test_profit_preflight_freezes_inputs_and_rejects_reconciled_fees(self):
        held = self.enter('BTC')
        self.a.price, self.b.price = 101, 101
        started, release = threading.Event(), threading.Event()
        coordinator = CloseCoordinator(self.s)
        estimate, observed = self.s._single_exit_estimate, []
        original_fee = held.entry_fees_usdc
        def read(snapshot):
            self.assertIsNot(snapshot, held)
            started.set()
            self.assertTrue(release.wait(2))
            observed.append(snapshot.entry_fees_usdc)
            return estimate(snapshot)
        try:
            with patch.object(self.s, '_single_exit_estimate', side_effect=read):
                coordinator.poll([(held, '盈利条件')])
                self.assertTrue(started.wait(1))
                held.entry_fees_usdc = original_fee + 100
                release.set()
                self.assertFalse(self.s.close_positions([], coordinator=coordinator)[held.id])
        finally:
            release.set()
        self.assertEqual(observed, [original_fee])
        self.assertEqual(held.status, 'open')
        self.assertFalse(held.close_attempts)
        self.assertFalse(self.a.closes + self.b.closes)

    def test_profit_quote_expiring_before_coordinator_resumes_cannot_close(self):
        held = self.enter('BTC')
        self.a.price, self.b.price = 101, 101
        estimate = self.s._single_exit_estimate
        def expired(snapshot):
            result = estimate(snapshot)
            self.assertTrue(self.s._single_profit_ok(result))
            for leg in result['legs'].values():
                leg['quote']['submit_deadline_monotonic'] = time.monotonic() - 1
            return result
        with patch.object(self.s, '_single_exit_estimate', side_effect=expired):
            self.assertFalse(self.s.close_positions([(held, '盈利条件')])[held.id])
        self.assertEqual(held.status, 'open')
        self.assertIsNone(held.close_started_time)
        self.assertFalse(held.close_attempts)
        self.assertFalse(self.a.closes + self.b.closes)

    def test_stop_cancels_read_only_close_preflight_without_sending(self):
        held = self.enter('BTC')
        self.a.price, self.b.price = 101, 101
        started, release = threading.Event(), threading.Event()
        coordinator = CloseCoordinator(self.s)
        estimate, future = self.s._single_exit_estimate, None
        def read(snapshot):
            started.set()
            self.assertTrue(release.wait(2))
            return estimate(snapshot)
        try:
            with patch.object(self.s, '_single_exit_estimate', side_effect=read):
                coordinator.poll([(held, '盈利条件')])
                self.assertTrue(started.wait(1))
                future = next(iter(coordinator.futures()))
                result = self.s.close_positions([], coordinator=coordinator, stopping=lambda: True)
                self.assertFalse(result[held.id])
                self.assertFalse(coordinator.busy)
                self.assertFalse(release.is_set(), 'stop waited for an unsigned read')
        finally:
            release.set()
            if future is not None:
                future.result(timeout=1)
        self.assertEqual(held.status, 'open')
        self.assertFalse(held.close_attempts)
        self.assertFalse(self.a.closes + self.b.closes)


class DiagnosticBatchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.history = TradeHistory(Path(self.tmp.name) / 'events.sqlite')
        self.history.prepare_indexes()

    def test_quote_logs_share_commit_but_receipt_is_durable_before_scope_returns(self):
        original = self.history._append_rows
        with patch.object(self.history, '_append_rows', wraps=original) as writes:
            with self.history.execution_scope('entry'), self.history.batch_diagnostics():
                self.history.append('stage_completed', stage='quote', elapsed_ms=0)
                self.history.append('quote_evaluation', net_edge_bps=10)
                self.assertFalse(self.history.recent())
                self.history.append('entry_receipt', filled_size=1, confirmed=True)
                self.assertEqual(writes.call_count, 1)
                self.assertEqual(len(writes.call_args.args[0]), 3)
                self.assertEqual(self.history.recent()[0]['event'], 'entry_receipt')
        self.assertEqual([e['event'] for e in reversed(self.history.recent())],
                         ['stage_completed', 'quote_evaluation', 'entry_receipt'])

    def test_failure_flushes_prior_details_and_scope_cannot_hide_durable_write_errors(self):
        with self.assertRaisesRegex(ValueError, 'validation'):
            with self.history.batch_diagnostics():
                self.history.append('quote_evaluation', net_edge_bps=10)
                self.history.append('stage_failed', reason='failed')
                self.assertEqual(self.history.recent()[0]['event'], 'stage_failed')
                raise ValueError('validation')
        with patch.object(self.history, '_append_rows', side_effect=sqlite3.OperationalError('busy')):
            with self.assertRaises(sqlite3.OperationalError), self.history.batch_diagnostics():
                self.history.append('entry_receipt', filled_size=1)

    def test_copied_quote_contexts_flush_in_one_transaction_without_losing_rows(self):
        from contextvars import copy_context
        with self.history.batch_diagnostics(), ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(copy_context().run, self.history.append,
                                   'stage_completed', stage=str(n)) for n in range(8)]
            for future in futures:
                future.result(1)
            self.history.append('entry_receipt', filled_size=1)
        rows = self.history.recent()
        self.assertEqual(len(rows), 9)
        self.assertEqual(rows[0]['event'], 'entry_receipt')


if __name__ == '__main__':
    unittest.main()
