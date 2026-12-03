"""Acceptance releases the account lane; unknown submission never does."""
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

from src.common.market_data import utc_now
from src.execution.close_dispatch import CloseDispatch, CloseDispatchBlocked
from src.execution.journal import OrderJournal
from src.lighter.execution import LighterExecutionAdapter
from src.arcus.execution import ArcusExecutionAdapter


class CloseDispatchTests(unittest.TestCase):
    def test_accepted_receipts_overlap_but_account_sends_stay_ordered(self):
        gate = CloseDispatch(threading.RLock())
        sending, accepted, second_sent = (threading.Event() for _ in range(3))
        def first():
            with gate.submission('first') as lease:
                lease.sending()
                sending.set()
                self.assertTrue(accepted.wait(2))
                lease.accepted()
                self.assertTrue(second_sent.wait(2))
                lease.complete({'confirmed': True})
        def second():
            with gate.submission('second') as lease:
                self.assertTrue(accepted.is_set())
                lease.sending()
                second_sent.set()
                lease.complete({'confirmed': True})
        with ThreadPoolExecutor(max_workers=2) as pool:
            one = pool.submit(first)
            self.assertTrue(sending.wait(1))
            two = pool.submit(second)
            self.assertFalse(second_sent.wait(.05))
            accepted.set()
            one.result(2); two.result(2)

    def test_ambiguous_submit_blocks_waiting_group_until_exact_order_reconciles(self):
        gate = CloseDispatch(threading.RLock())
        with gate.submission('lost') as lease:
            lease.sending()
        with self.assertRaises(CloseDispatchBlocked):
            with gate.submission('second'):
                self.fail('unknown submit must not release authorization')
        gate.reconciled('different-order', {'confirmed': True})
        with self.assertRaises(CloseDispatchBlocked):
            with gate.submission('third'):
                pass
        gate.reconciled('lost', {'confirmed': True})
        with gate.submission('after-reconcile') as lease:
            lease.sending()
            lease.complete({'confirmed': True})

    def test_queued_quote_is_checked_under_send_lock_and_expiry_does_not_lock_account(self):
        gate = CloseDispatch(threading.RLock())
        def expired():
            raise ValueError('expired quote')
        with self.assertRaisesRegex(ValueError, 'expired'):
            with gate.submission('old', validate=expired):
                self.fail('expired quote sent')
        with ThreadPoolExecutor(max_workers=1) as pool:
            def next_order():
                with gate.submission('fresh') as lease:
                    lease.sending()
                    lease.complete({'confirmed': True})
            pool.submit(next_order).result(1)

    def adapter(self, venue, root):
        journal = OrderJournal(root/(venue+'.sqlite'))
        if venue == 'lighter':
            public = Mock()
            public.get_market.side_effect = lambda symbol, **kw: (dict(symbol=symbol,
                market_id={'BTC': 1, 'ETH': 2}[symbol], market_type='perp', status='active',
                supported_size_decimals=3, supported_price_decimals=2,
                min_base_amount='.001', min_quote_amount='1'), utc_now())
            adapter = LighterExecutionAdapter(public, Mock(), journal, 7, enabled=True, poll_seconds=0)
            adapter.verified_fee_bps = 0
        else:
            client = Mock(api_key='verified')
            client.market.return_value = {'tick_size': '.01'}
            client.submit.side_effect = lambda symbol, *a, **kw: {'accepted': True, 'order_id': symbol}
            client.ws.fills = {}
            adapter = ArcusExecutionAdapter(client, journal, 'acct', enabled=True, fee_bps=0)
        return adapter

    def test_real_adapters_send_next_market_while_first_terminal_receipt_is_pending(self):
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue), tempfile.TemporaryDirectory() as folder:
                adapter = self.adapter(venue, Path(folder))
                first_waiting, second_waiting = threading.Event(), threading.Event()
                def receipt(symbol):
                    if symbol == 'BTC':
                        first_waiting.set()
                        self.assertTrue(second_waiting.wait(2))
                    else:
                        second_waiting.set()
                    return dict(confirmed=True, status='filled', filled_size=1,
                                average_price=99, fees_usdc=0, order_id=symbol)
                if venue == 'lighter':
                    adapter.bridge.call.return_value = {'accepted': True}
                    target = patch.object(adapter, '_reconcile', side_effect=lambda plan, index: receipt(plan['symbol']))
                else:
                    target = patch.object(adapter, '_wait_for_order', side_effect=lambda oid, symbol: receipt(symbol))
                def send(symbol):
                    quote = dict(symbol=symbol, size=1, bid=99, ask=100, updated_at=utc_now(),
                                 executable=True, instrument_type='perpetual')
                    return adapter.place_order(symbol, 'sell', 1, 99, 10, symbol, quote, reduce_only=True)
                with patch.object(adapter, 'validate_order', return_value=True), target, \
                        patch.object(adapter, '_receipt', side_effect=lambda observed, *a: observed, create=True), \
                        ThreadPoolExecutor(max_workers=2) as pool:
                    first = pool.submit(send, 'BTC')
                    self.assertTrue(first_waiting.wait(1))
                    second = pool.submit(send, 'ETH')
                    self.assertTrue(first.result(3)['confirmed'])
                    self.assertTrue(second.result(3)['confirmed'])

    def test_arcus_precheck_proofs_are_local_to_each_transport(self):
        with tempfile.TemporaryDirectory() as folder:
            adapter = self.adapter('arcus', Path(folder))
            barrier = threading.Barrier(2)
            def check(symbol):
                adapter._close_precheck = symbol
                barrier.wait(timeout=1)
                return adapter._close_precheck
            with ThreadPoolExecutor(max_workers=2) as pool:
                one, two = pool.submit(check, 'BTC'), pool.submit(check, 'ETH')
                self.assertEqual((one.result(2), two.result(2)), ('BTC', 'ETH'))

    def test_real_adapters_block_next_send_after_ambiguous_submission(self):
        for venue in ('lighter', 'arcus'):
            with self.subTest(venue=venue), tempfile.TemporaryDirectory() as folder:
                adapter = self.adapter(venue, Path(folder))
                def send(symbol):
                    quote = dict(symbol=symbol, size=1, bid=99, ask=100, updated_at=utc_now(),
                                 executable=True, instrument_type='perpetual')
                    return adapter.place_order(symbol, 'sell', 1, 99, 10, symbol, quote, reduce_only=True)
                if venue == 'lighter':
                    adapter.bridge.call.side_effect = TimeoutError('unknown send')
                    target = patch.object(adapter, '_reconcile', return_value={'confirmed': False, 'status': 'unknown'})
                    submitted = adapter.bridge.call
                else:
                    adapter.client.submit.side_effect = TimeoutError('unknown send')
                    target = patch.object(adapter, '_wait_for_order')
                    submitted = adapter.client.submit
                with patch.object(adapter, 'validate_order', return_value=True), target:
                    self.assertFalse(send('BTC')['confirmed'])
                    blocked = send('ETH')
                self.assertTrue(blocked['confirmed'])
                self.assertFalse(blocked['submitted'])
                self.assertEqual(submitted.call_count, 1)
