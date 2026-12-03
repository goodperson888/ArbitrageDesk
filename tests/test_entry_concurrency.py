"""Offline entries overlap I/O without sharing collateral or position writes."""
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import test_multi_position_execution as fixtures
import test_close_dispatch as dispatch_fixtures
from src.common.live_feed import SocketFeed
from src.common.market_data import utc_now
from src.execution.entry_scheduler import EntryBatch, EntryTask, _task
from src.execution.worker import ExecutionWorker


class BudgetTrader(fixtures.PortfolioTrader):
    balance = 150

    @staticmethod
    def entry_available_balance(state):
        return state['balance']

    def read_entry_account_state(self):
        # Deliberately lag account settlement: a batch cannot spend this twice.
        return {'balance': self.balance}

    def validate_order(self, symbol, quantity, reduce_only=False, side=None, account_state=None):
        state = account_state or self.read_entry_account_state()
        if not reduce_only and quantity * self.price > self.entry_capital_balance(state['balance'], symbol, side):
            raise ValueError('insufficient balance')
        super().validate_order(symbol, quantity, reduce_only, side)
        return {'available_balance': str(state['balance'])}


class EntryConcurrencyTests(unittest.TestCase):
    setUp = fixtures.MultiPositionTests.setUp
    opportunity = fixtures.MultiPositionTests.opportunity

    def prepared(self, *symbols):
        return [self.s.prepare_entry_candidate(self.opportunity(symbol)) for symbol in symbols]

    def test_two_first_receipts_overlap_and_all_positions_are_written_on_coordinator(self):
        first_waiting, second_sent = threading.Event(), threading.Event()
        original, saved, owner = self.a.place_order, self.s._save, threading.get_ident()
        writers = []
        def send(symbol, *args, **kw):
            if symbol == 'BTC':
                first_waiting.set()
                self.assertTrue(second_sent.wait(2), 'second group waited for first receipt')
            else:
                second_sent.set()
            return original(symbol, *args, **kw)
        def save():
            writers.append(threading.get_ident())
            return saved()
        with patch.object(self.a, 'place_order', side_effect=send), patch.object(self.s, '_save', side_effect=save):
            results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH', 'SUI'))
        self.assertEqual(len(results), 2)
        self.assertTrue(all(row[1] for row in results))
        self.assertEqual({p.symbol for p in self.s.positions}, {'BTC', 'ETH'})
        self.assertEqual(set(writers), {owner})
        self.assertTrue(first_waiting.is_set())
        self.assertTrue(all(p.variational_size == p.lighter_size for p in self.s.positions))

    def test_reservations_resize_second_group_using_same_lagging_account_balance(self):
        for trader in (self.a, self.b):
            trader.__class__ = BudgetTrader
        results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH'))
        self.assertTrue(all(row[1] for row in results), results)
        self.assertEqual(len(results), 2)
        self.assertLess(self.s.positions[1].entry_size_variational, self.s.positions[0].entry_size_variational)
        for trader, leg in ((self.a, 'variational'), (self.b, 'lighter')):
            self.assertLessEqual(sum(getattr(p, 'entry_size_' + leg) * trader.price for p in self.s.positions), 150)

    def test_aggregate_limit_and_cumulative_target_include_both_inflight_groups(self):
        self.s.max_total_position_notional = 150
        results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH'), target_remaining=120)
        self.assertTrue(any(row[1] for row in results))
        self.assertLessEqual(sum(self.s._position_paired_notional(p) for p in self.s.positions), 120)
        self.assertTrue(all(p.variational_size == p.lighter_size for p in self.s.positions))

    def test_single_slot_still_allows_only_one_group(self):
        self.s.max_positions = 1
        results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH'))
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0][1])
        self.assertEqual(len(self.s.positions), 1)

    def test_daily_attempt_limit_is_rechecked_after_parallel_preparation(self):
        self.s.max_trades_per_day = 1
        results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH'))
        self.assertEqual(sum(bool(row[1]) for row in results), 1)
        self.assertEqual(self.s.daily_trades, 1)

    def test_partial_first_fill_rolls_back_without_discarding_peer_receipts(self):
        original = self.a.place_order
        def send(symbol, *args, **kw):
            result = original(symbol, *args, **kw)
            if symbol == 'BTC':
                self.a.exposures[symbol] = -.5555
                result['filled_size'] = .5555
            return result
        with patch.object(self.a, 'place_order', side_effect=send):
            results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH'))
        statuses = {p.symbol: p.status for p in self.s.positions}
        self.assertEqual(statuses, {'BTC': 'closed', 'ETH': 'open'})
        self.assertEqual(sum(bool(row[1]) for row in results), 1)

    def test_one_unknown_drains_the_other_signed_group_and_keeps_third_unsent(self):
        original, peer_sent = self.a.place_order, threading.Event()
        def send(symbol, *args, **kw):
            if symbol == 'BTC':
                self.assertTrue(peer_sent.wait(2))
                return {'confirmed': False, 'status': 'unknown'}
            peer_sent.set()
            return original(symbol, *args, **kw)
        with patch.object(self.a, 'place_order', side_effect=send):
            results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH', 'SUI'))
        self.assertTrue(self.s.halted_reason)
        self.assertEqual(len(results), 2)
        self.assertEqual({p.symbol: p.status for p in self.s.positions}, {'BTC': 'reconcile_required', 'ETH': 'open'})
        self.assertTrue(any(row[1] for row in results))

    def test_stop_blocks_unsigned_group_but_completes_already_filled_hedge(self):
        stop, submitted = threading.Event(), threading.Event()
        original, check = self.a.place_order, self.b.precheck_order
        def send(*args, **kw):
            result = original(*args, **kw)
            stop.set()
            submitted.set()
            return result
        def precheck(symbol, *args, **kw):
            if symbol == 'ETH':
                self.assertTrue(submitted.wait(2))
            return check(symbol, *args, **kw)
        with patch.object(self.a, 'place_order', side_effect=send), patch.object(self.b, 'precheck_order', side_effect=precheck):
            self.s.execute_entry_groups(self.prepared('BTC', 'ETH'), stopping=stop.is_set)
        self.assertEqual([p.symbol for p in self.s.positions], ['BTC'])
        self.assertEqual(self.s.positions[0].status, 'open')

    def test_candidate_callback_error_still_collects_the_signed_entry_result(self):
        release, original = threading.Event(), self.a.place_order
        def send(*args, **kw):
            self.assertTrue(release.wait(2))
            return original(*args, **kw)
        def more():
            if self.s.positions:
                release.set()
                raise RuntimeError('candidate callback failed')
        with patch.object(self.a, 'place_order', side_effect=send):
            results = self.s.execute_entry_groups(self.prepared('BTC'), more_prepared=more)
        self.assertTrue(self.s.halted_reason)
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0][1])
        self.assertEqual(self.s.positions[0].status, 'open')

    def test_account_proofs_are_independent_between_group_execution_ids(self):
        barrier = threading.Barrier(2)
        def check(symbol):
            with self.s.history.execution_scope(symbol):
                self.a.precheck_order(symbol, 1, 'buy')
                barrier.wait(timeout=2)
                proof = self.a.consume_entry_precheck(symbol, 1, 'buy', {'bid': 101, 'ask': 102})
                self.a.release_entry_precheck()
                return proof
        with ThreadPoolExecutor(max_workers=2) as pool:
            one, two = pool.submit(check, 'BTC'), pool.submit(check, 'ETH')
            self.assertTrue(one.result(3))
            self.assertTrue(two.result(3))

    def test_parallel_routes_keep_their_own_platforms_during_preparation_and_fills(self):
        plans = [self.s.prepare_entry_candidate(self.opportunity('BTC', 0)),
                 self.s.prepare_entry_candidate(self.opportunity('ETH', 2))]
        results = self.s.execute_entry_groups(plans)
        self.assertTrue(all(row[1] for row in results))
        positions = {p.symbol: p for p in self.s.positions}
        self.assertEqual((positions['BTC'].variational_venue, positions['BTC'].lighter_venue), ('lighter', 'lighter_rh'))
        self.assertEqual((positions['ETH'].variational_venue, positions['ETH'].lighter_venue), ('lighter_rh', 'arcus'))
        self.assertEqual([r[0] for r in self.a.sends], ['BTC'])
        self.assertEqual([r[0] for r in self.c.sends], ['ETH'])

    def test_percentage_reserve_is_preserved_across_both_pending_groups(self):
        for trader in (self.a, self.b):
            trader.__class__ = BudgetTrader
        self.s.config['trading']['capital_reserve_percent'] = 25
        results = self.s.execute_entry_groups(self.prepared('BTC', 'ETH'))
        self.assertTrue(any(row[1] for row in results))
        for trader, leg in ((self.a, 'variational'), (self.b, 'lighter')):
            spent = sum(getattr(p, 'entry_size_' + leg) * trader.price for p in self.s.positions)
            self.assertLessEqual(spent, 150 * .75)

    def test_slow_readonly_precheck_does_not_own_the_hedge_signing_lane(self):
        self.a.__class__ = BudgetTrader
        started, release, acquired = threading.Event(), threading.Event(), threading.Event()
        original = self.a.read_entry_account_state
        def read():
            started.set()
            self.assertTrue(release.wait(2))
            return original()
        def check():
            task = EntryTask(EntryBatch(self.s, lambda: False), {}, execution_id='read')
            task.batch.tasks.append(task)
            token = _task.set(task)
            try:
                with self.s.history.execution_scope('read'):
                    self.a.precheck_order('BTC', .1, 'buy', allow_resize=True,
                        reference_price=102, quantity_step=.001)
            finally:
                _task.reset(token)
        def sign():
            with self.a.lock:
                acquired.set()
        with patch.object(self.a, 'read_entry_account_state', side_effect=read), ThreadPoolExecutor(max_workers=2) as pool:
            one = pool.submit(check)
            try:
                self.assertTrue(started.wait(1))
                two = pool.submit(sign)
                self.assertTrue(acquired.wait(.5), 'account GET held hedge signing lock')
            finally:
                release.set()
            one.result(3)
            two.result(1)

    def test_worker_counts_both_groups_toward_cumulative_target(self):
        worker = ExecutionWorker(self.s, ['BTC', 'ETH'], kill_path=Path(self.tmp.name)/'STOP',
                                 live=True, single_position_cycle=False, target_notional=250)
        plans = self.prepared('BTC', 'ETH')
        with worker._continuous_limits(), patch.object(worker, '_collect_prepared', side_effect=[*plans, None]):
            result = worker._attempt_prepared_candidates([row['opportunity'] for row in plans])
        self.assertTrue(result[0])
        self.assertEqual(worker._entry_notional(), sum(self.s._position_paired_notional(p) for p in self.s.positions))
        self.assertEqual(len(self.s.positions), 2)

    def test_watchers_recompute_changed_symbol_only_and_recover_full_scan(self):
        worker = ExecutionWorker(self.s, ['BTC', 'ETH'], live=True)
        feed = SocketFeed('wss://offline.invalid')
        self.a._reference_feed = feed
        worker._sync_entry_quote_watches()
        scans = []
        def scan(symbols):
            scans.append(tuple(symbols))
            return [self.opportunity(s) for s in symbols], ()
        worker._cached_entry_candidates(scan)
        feed._quote_changed('ETH')
        current, _ = worker._cached_entry_candidates(scan)
        self.assertEqual(scans, [('BTC', 'ETH'), ('ETH',)])
        self.assertEqual({p.symbol for p in current}, {'BTC', 'ETH'})
        worker._cached_entry_candidates(scan)
        self.assertEqual(len(scans), 2)
        worker._reference_scan_at = time.monotonic() - 2
        worker._cached_entry_candidates(scan)
        self.assertEqual(scans[-1], ('BTC', 'ETH'))


class EntryAdapterDispatchTests(unittest.TestCase):
    adapter = dispatch_fixtures.CloseDispatchTests.adapter

    def test_native_entry_receipts_overlap_after_account_acceptance(self):
        import tempfile
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue), tempfile.TemporaryDirectory() as folder:
                adapter = self.adapter(venue, Path(folder))
                second_sent = threading.Event()
                def receipt(symbol):
                    if symbol == 'BTC':
                        self.assertTrue(second_sent.wait(2))
                    else:
                        second_sent.set()
                    return dict(confirmed=True, status='filled', filled_size=1,
                                average_price=99, fees_usdc=0, order_id=symbol)
                if venue == 'lighter':
                    adapter.bridge.call.return_value = {'accepted': True}
                    target = patch.object(adapter, '_reconcile', side_effect=lambda plan, index: receipt(plan['symbol']))
                else:
                    target = patch.object(adapter, '_wait_for_order', side_effect=lambda oid, symbol: receipt(symbol))
                def send(symbol):
                    token = _task.set(EntryTask(None, {}))
                    try:
                        quote = dict(symbol=symbol, size=1, bid=99, ask=100, updated_at=utc_now(),
                                     executable=True, instrument_type='perpetual')
                        return adapter.place_order(symbol, 'sell', 1, 99, 10, symbol, quote)
                    finally:
                        _task.reset(token)
                with patch.object(adapter, 'validate_order', return_value=True), target, \
                        patch.object(adapter, '_receipt', side_effect=lambda observed, *a: observed, create=True), \
                        ThreadPoolExecutor(max_workers=2) as pool:
                    one, two = pool.submit(send, 'BTC'), pool.submit(send, 'ETH')
                    self.assertTrue(one.result(3)['confirmed'])
                    self.assertTrue(two.result(3)['confirmed'])

    def test_native_unknown_entry_blocks_next_first_leg_before_transport(self):
        import tempfile
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue), tempfile.TemporaryDirectory() as folder:
                adapter = self.adapter(venue, Path(folder))
                if venue == 'lighter':
                    adapter.bridge.call.side_effect = TimeoutError('unknown')
                    target = patch.object(adapter, '_reconcile', return_value={'confirmed': False, 'status': 'unknown'})
                    submit = adapter.bridge.call
                else:
                    adapter.client.submit.side_effect = TimeoutError('unknown')
                    target = patch.object(adapter, '_wait_for_order')
                    submit = adapter.client.submit
                def send(symbol):
                    token = _task.set(EntryTask(None, {}))
                    try:
                        quote = dict(symbol=symbol, size=1, bid=99, ask=100, updated_at=utc_now(),
                                     executable=True, instrument_type='perpetual')
                        return adapter.place_order(symbol, 'sell', 1, 99, 10, symbol, quote)
                    finally:
                        _task.reset(token)
                with patch.object(adapter, 'validate_order', return_value=True), target:
                    self.assertFalse(send('BTC')['confirmed'])
                    blocked = send('ETH')
                self.assertTrue(blocked['confirmed'])
                self.assertFalse(blocked['submitted'])
                self.assertEqual(submit.call_count, 1)

    def test_only_acknowledged_current_process_intents_can_overlap(self):
        import tempfile
        from src.execution.journal import OrderJournal
        with tempfile.TemporaryDirectory() as folder:
            journal = OrderJournal(Path(folder)/'orders.sqlite')
            first, _ = journal.reserve('venue', 'account', 'first', {})
            with self.assertRaises(RuntimeError):
                journal.reserve('venue', 'account', 'second', {})
            journal.reserve('venue', 'account', 'second', {}, accepted_client_ids=['first'])
            journal.finish(first['seq'], {'confirmed': False, 'status': 'unknown'})
            with self.assertRaises(RuntimeError):
                journal.reserve('venue', 'account', 'third', {}, accepted_client_ids=['first', 'second'])
