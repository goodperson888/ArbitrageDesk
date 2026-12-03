"""Offline regressions for proof reuse across the entry and residual window."""
import unittest
import threading
from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import test_account_snapshots as fixtures
from src.common.market_data import utc_now
from src.execution.account_evidence import AccountEvidence, close_account_evidence
from src.execution.close_scheduler import finish_close
from src.strategy.close_execution import CloseRetryReads
from src.strategy.arbitrage_strategy import ArbitrageStrategy, Position


class AccountEvidenceTests(unittest.TestCase):
    setUp = fixtures.AccountAdapterTests.setUp
    lighter = fixtures.AccountAdapterTests.lighter
    arcus = fixtures.AccountAdapterTests.arcus
    attach = fixtures.AccountAdapterTests.attach

    def arm(self, adapter, clock):
        adapter.client.ws._ready.set()
        self.attach(adapter)
        adapter.precheck_order('BTC', 1, 'buy')
        clock[0] = 101.55
        adapter.arm_entry_hedge_precheck('BTC', 1, 'buy', {'bid': 99, 'ask': 100}, 5)

    def test_hedge_reuses_exact_committed_proof_after_normal_cache_expires(self):
        clock = [100.]
        adapter = self.arcus()
        with self.history.execution_scope('pair'), patch('time.monotonic', side_effect=lambda: clock[0]):
            self.arm(adapter, clock)
            clock[0] = 102.7
            self.assertIsNone(adapter._account_snapshot_cache.get())
            adapter.activate_entry_hedge_precheck('BTC', 1, 'buy')
            self.assertTrue(adapter.consume_entry_precheck('BTC', 1, 'buy', {'bid': 99, 'ask': 100}))
            self.assertFalse(adapter.consume_entry_precheck('BTC', 1, 'buy', {'bid': 99, 'ask': 100}))
        adapter.client.account.assert_called_once()
        adapter.client.positions.assert_called_once()
        adapter.client.orders.assert_called_once()

    def test_extension_requires_first_fill_and_stays_bound_to_account_and_attempt(self):
        for change in ('no_fill', 'notification', 'identity', 'generation', 'uncertain',
                       'expired', 'wrong_side', 'wrong_size', 'other_attempt', 'balance'):
            with self.subTest(change=change):
                clock = [100.]
                adapter = self.arcus()
                with self.history.execution_scope('pair'), patch('time.monotonic', side_effect=lambda: clock[0]):
                    self.arm(adapter, clock)
                    clock[0] = 102.7
                    if change != 'no_fill':
                        adapter.activate_entry_hedge_precheck('BTC', 1, 'buy')
                    if change == 'notification': adapter.client.ws.account_revision += 1
                    if change == 'identity': adapter.client.account_index = 8
                    if change == 'generation': adapter._account_snapshot_cache.invalidate()
                    if change == 'uncertain': adapter._account_snapshot_cache.uncertain = True
                    if change == 'expired': clock[0] = 103.56
                    size, side = (.9 if change == 'wrong_size' else 1), ('sell' if change == 'wrong_side' else 'buy')
                    quote = {'bid': 99, 'ask': 2000 if change == 'balance' else 100}
                    if change == 'other_attempt':
                        with self.history.execution_scope('other'):
                            self.assertFalse(adapter.consume_entry_precheck('BTC', size, side, quote))
                    else:
                        self.assertFalse(adapter.consume_entry_precheck('BTC', size, side, quote))

    def test_partial_first_fill_only_narrows_the_reserved_hedge(self):
        clock = [100.]
        adapter = self.arcus()
        with self.history.execution_scope('pair'), patch('time.monotonic', side_effect=lambda: clock[0]):
            self.arm(adapter, clock)
            clock[0] = 102.7
            adapter.activate_entry_hedge_precheck('BTC', .4, 'buy')
            self.assertTrue(adapter.consume_entry_precheck('BTC', .4, 'buy', {'bid': 99, 'ask': 100}))

    def test_stale_proof_is_blocked_before_first_leg_and_disconnected_stream_cannot_extend_it(self):
        adapter = self.arcus()
        clock = [100.]
        with self.history.execution_scope('pair'), patch('time.monotonic', side_effect=lambda: clock[0]):
            self.attach(adapter)
            adapter.precheck_order('BTC', 1, 'buy')
            adapter.arm_entry_hedge_precheck('BTC', 1, 'buy', {'bid': 99, 'ask': 100}, 5)
            self.assertIsNone(adapter._attempt_value('hedge_precheck'))
            clock[0] = 102.1
            with self.assertRaisesRegex(ValueError, '首腿未提交'):
                adapter.arm_entry_hedge_precheck('BTC', 1, 'buy', {'bid': 99, 'ask': 100}, 5)

    def close_adapter(self, venue):
        if venue == 'arcus':
            adapter = self.arcus([dict(symbol='BTC-USD', size='1', side='long')])
            adapter.client.submit.return_value = dict(accepted=False, error='fixture rejection')
            return adapter
        adapter = self.lighter([dict(market_id=1, position='1', sign=1)])
        def call(name, *args):
            if name == 'active_orders': return []
            if name == 'submit': return {'accepted': True}
            if name == 'find_order':
                return dict(owner_account_index=7, market_index=1, client_order_index=args[1],
                    is_ask=True, reduce_only=True, initial_base_amount='1', status='filled',
                    filled_base_amount='1', filled_quote_amount='99', order_id='close', order_index=9)
            raise AssertionError(name)
        adapter.bridge.call.side_effect = call
        return adapter

    def test_retry_reads_position_and_orders_once_and_reuses_it_in_real_transport(self):
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue):
                adapter = self.close_adapter(venue)
                with patch.object(adapter, 'validate_order', wraps=adapter.validate_order) as validate:
                    snapshot, proof = adapter.prepare_close_retry('BTC', 'long', 1)
                    self.assertEqual(snapshot['qty'], 1)
                    quote = dict(symbol='BTC', size=1, bid=99, ask=100, updated_at=utc_now(),
                                 executable=True, instrument_type='perpetual')
                    result = adapter.close_position_from_proof('BTC', 'long', 1, 'close-proof', proof, quote)
                    self.assertEqual(validate.call_count, 1)
                    self.assertEqual(result['account_check_source'], 'reused_close')
                if venue == 'arcus':
                    adapter.client.positions.assert_called_once()
                    adapter.client.orders.assert_called_once()
                    adapter.client.account.assert_not_called()
                else:
                    adapter.public.client.get.assert_called_once()
                    self.assertEqual([c.args for c in adapter.bridge.call.call_args_list if c.args[0]=='active_orders'],
                                     [('active_orders', 1)])

    def test_initial_unwind_reuses_the_complete_read_in_the_real_lighter_transport(self):
        adapter, peer = self.close_adapter('lighter'), self.arcus()
        strategy = ArbitrageStrategy({'mode': 'live', 'state_path': str(Path(self.tmp.name) / 'state.json')},
                                     adapter, peer)
        from src.api_v2.center_statistics import close_service
        self.addCleanup(close_service, strategy.market_history)
        self.addCleanup(strategy.close_diagnostics.writer.flush, 1)
        position = Position('BTC', 'long', 'sell', 1, 0, 100, 100, datetime.now(), status='hedging',
                            entry_size_variational=1, variational_venue='lighter', lighter_venue='arcus')
        strategy.positions.append(position)
        quote = dict(symbol='BTC', size=1, bid=99, ask=100, updated_at=utc_now(),
                     executable=True, instrument_type='perpetual', fee_bps=0)
        with patch.object(adapter, 'get_executable_quote', return_value=quote), \
                patch.object(adapter, 'cached_sizing_book', return_value=None), \
                patch.object(adapter, 'reconcile_funding', return_value={'complete': True, 'funding_usdc': 0}):
            self.assertFalse(strategy._unwind(position, category='edge'))
        self.assertEqual(position.status, 'closed')
        adapter.public.client.get.assert_called_once()
        self.assertEqual([c.args for c in adapter.bridge.call.call_args_list if c.args[0] == 'active_orders'],
                         [('active_orders', 1)])
        events = [row['detail'] for row in strategy.history.recent() if row['event'] == 'close_receipt']
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['account_check_source'], 'reused_close')

    def test_first_profitable_pair_passes_complete_proof_to_the_real_transports(self):
        from test_parallel_close import Trader
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue):
                adapter = self.close_adapter(venue)
                peer = Trader('arcus' if venue == 'lighter' else 'lighter', 'short', size=1)
                peer.responses = [dict(confirmed=True, status='canceled', filled_size=0)]
                strategy = ArbitrageStrategy(dict(mode='live',
                    state_path=str(Path(self.tmp.name) / (venue + '-pair.json'))), adapter, peer)
                from src.api_v2.center_statistics import close_service
                self.addCleanup(close_service, strategy.market_history)
                self.addCleanup(strategy.close_diagnostics.writer.flush, 1)
                position = Position('BTC', 'long', 'short', 1, 1, 98, 101, datetime.now(), status='open',
                    entry_size_variational=1, entry_size_lighter=1,
                    variational_venue=venue, lighter_venue=peer.venue)
                strategy.positions.append(position)
                quote = dict(symbol='BTC', size=1, bid=99, ask=100, bid_vwap=99, ask_vwap=100,
                    updated_at=utc_now(), executable=True, instrument_type='perpetual', fee_bps=0)
                with patch.object(adapter, 'get_executable_quote', return_value=quote), \
                        patch.object(adapter, 'cached_sizing_book', return_value=None), \
                        patch.object(adapter, 'cached_reference_quote', return_value=None), \
                        patch.object(adapter, 'reconcile_funding', return_value={'complete': True, 'funding_usdc': 0}), \
                        patch.object(adapter, 'validate_order', wraps=adapter.validate_order) as validate:
                    strategy.close_position(position, '价差收敛')
                self.assertEqual(validate.call_count, 1)
                if venue == 'arcus':
                    adapter.client.positions.assert_called_once()
                    adapter.client.orders.assert_called_once()
                    adapter.client.account.assert_not_called()
                else:
                    adapter.public.client.get.assert_called_once()
                    self.assertEqual([c.args for c in adapter.bridge.call.call_args_list if c.args[0] == 'active_orders'],
                                     [('active_orders', 1)])
                receipts = [row['detail'] for row in strategy.history.recent() if row['event'] == 'close_receipt'
                            and row['detail'].get('venue') == venue]
                self.assertTrue(receipts)
                self.assertEqual(receipts[0]['account_check_source'], 'reused_close')

    def test_profit_preparation_can_reuse_existing_complete_cache_without_renewing_its_age(self):
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue):
                adapter = self.close_adapter(venue)
                clock = [100.]
                with patch('time.monotonic', side_effect=lambda: clock[0]):
                    cache = self.attach(adapter)
                    clock[0] = 101.5
                    snapshot, proof = adapter.prepare_close_retry('BTC', 'long', 1, reuse_account=True)
                    self.assertEqual(snapshot['qty'], 1)
                    self.assertEqual(proof.deadline, 102.)
                    self.assertTrue(proof.current(adapter, 'BTC', 1, 'sell'))
                    clock[0] = 102.01
                    self.assertFalse(proof.current(adapter, 'BTC', 1, 'sell'))
                    self.assertIsNone(cache.get())
                if venue == 'arcus':
                    adapter.client.positions.assert_called_once()
                    adapter.client.orders.assert_called_once()
                else:
                    adapter.public.client.get.assert_called_once()
                    self.assertEqual([c.args for c in adapter.bridge.call.call_args_list if c.args[0] == 'active_orders'],
                                     [('active_orders', None)])

    def test_strict_profit_proof_expiry_never_falls_back_to_a_hidden_account_read(self):
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue):
                adapter = self.close_adapter(venue)
                _, proof = adapter.prepare_close_retry('BTC', 'long', 1)
                proof.deadline = 0
                quote = dict(symbol='BTC', size=1, bid=99, ask=100, updated_at=utc_now(),
                             executable=True, instrument_type='perpetual')
                with patch.object(adapter, 'validate_order', side_effect=AssertionError('duplicate account read')) as validate, \
                        close_account_evidence(proof, required=True):
                    result = adapter.place_order('BTC', 'sell', 1, 99, 5, venue + '-expired', quote, reduce_only=True)
                self.assertFalse(result['submitted'])
                self.assertTrue(result['confirmed'])
                self.assertEqual(result['status'], 'rejected')
                validate.assert_not_called()
                if venue == 'arcus':
                    adapter.client.submit.assert_not_called()
                else:
                    self.assertFalse(any(c.args[0] == 'submit' for c in adapter.bridge.call.call_args_list))

    def test_retry_account_change_cannot_reuse_the_old_authorization(self):
        adapter = self.close_adapter('arcus')
        _, proof = adapter.prepare_close_retry('BTC', 'long', 1)
        adapter.client.ws.account_revision += 1
        adapter.client.positions.return_value = {'positions': []}
        quote = dict(symbol='BTC', size=1, bid=99, ask=100, updated_at=utc_now(),
                     executable=True, instrument_type='perpetual')
        result = adapter.close_position_from_proof('BTC', 'long', 1, 'changed', proof, quote)
        self.assertFalse(result['submitted'])
        adapter.client.submit.assert_not_called()

    def test_account_change_while_waiting_for_send_lock_blocks_before_signing(self):
        adapter = self.close_adapter('arcus')
        _, proof = adapter.prepare_close_retry('BTC', 'long', 1)
        quote = dict(symbol='BTC', size=1, bid=99, ask=100, updated_at=utc_now(),
                     executable=True, instrument_type='perpetual')
        entered = threading.Event()
        original = proof.consume
        def consume(*args):
            result = original(*args)
            entered.set()
            return result
        proof.consume = consume
        with ThreadPoolExecutor(max_workers=1) as pool:
            adapter.lock.acquire()
            try:
                future = pool.submit(adapter.close_position_from_proof, 'BTC', 'long', 1,
                                     'queued', proof, quote)
                self.assertTrue(entered.wait(1))
                adapter.client.ws.account_revision += 1
            finally:
                adapter.lock.release()
            result = future.result(timeout=2)
        self.assertFalse(result['submitted'])
        adapter.client.submit.assert_not_called()

    def test_coordinator_preserves_exact_retry_proof_across_transport_threads(self):
        adapter = self.close_adapter('arcus')
        position = Mock(id='p', symbol='BTC', close_attempts={'lighter': 1},
                        close_order_results={'lighter': {'client_order_id': 'previous'}})
        leg = ('lighter', adapter, 'long', 1)
        with CloseRetryReads() as reads:
            reads.start(position, leg)
            snapshot = finish_close(reads.snapshot_steps(position, leg))
            proof = reads.take_proof(position, leg)
            self.assertEqual(snapshot['qty'], 1)
            self.assertIsInstance(proof, AccountEvidence)
            self.assertIsNone(reads.take_proof(position, leg))
            self.assertTrue(proof.consume(adapter, 'BTC', 1, 'sell'))
            self.assertFalse(proof.consume(adapter, 'BTC', 1, 'sell'))


if __name__ == '__main__':
    unittest.main()
