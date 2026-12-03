"""Offline accounting and request-volume regressions for funding caching."""
import asyncio
from datetime import datetime, timedelta
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from src.common.rate_limit import RateLimitError
from src.execution.funding_cache import incremental_start, merge_window, usable_funding
from src.execution.exit_funding_reads import ExitFundingReads
from src.lighter.execution import LighterExecutionAdapter, OfficialSDKTransport
from src.lighter.api_trader import LighterApiTrader
import httpx


class FundingWindowTests(unittest.TestCase):
    def setUp(self):
        self.opened = datetime.fromtimestamp(1000)
        self.end = datetime.fromtimestamp(2000)

    def snapshot(self, rows, venue='lighter'):
        from src.execution.funding_cache import row_total
        return dict(complete=True, rows=rows, funding_usdc=row_total(rows, venue))

    def test_overlap_replaces_corrections_and_keeps_distinct_equal_payments(self):
        rows = [dict(timestamp=1100, change='-.1'), dict(timestamp=1950, change='.2')]
        first, ledger = merge_window(None, self.snapshot(rows), self.opened, self.opened,
                                     self.end, 100, 'lighter')
        start = incremental_start(ledger, self.opened, self.end, 130)
        self.assertEqual(start.timestamp(), 1880)
        changed = [dict(timestamp=1950, change='.3'), dict(timestamp=2005, change='-.2'),
                   dict(timestamp=2005, change='-.2')]
        second, updated = merge_window(ledger, self.snapshot(changed), self.opened, start,
                                       datetime.fromtimestamp(2030), 130, 'lighter')
        self.assertAlmostEqual(second['funding_usdc'], -.2)
        self.assertEqual(len(second['rows']), 4)
        self.assertEqual(first['rows'], rows)  # no mutation of published snapshot
        self.assertEqual(updated['full_at'], 100)
        self.assertEqual(incremental_start(updated, self.opened, self.end, 700), self.opened)

    def test_empty_overlap_removes_corrected_rows_and_periodic_full_replaces_all(self):
        rows = [dict(timestamp=1100, change='-.1'), dict(timestamp=1950, change='.2')]
        _, ledger = merge_window(None, self.snapshot(rows), self.opened, self.opened, self.end, 100, 'lighter')
        result, _ = merge_window(ledger, self.snapshot([]), self.opened, datetime.fromtimestamp(1880),
                                 self.end, 130, 'lighter')
        self.assertEqual(result['funding_usdc'], -.1)
        result, _ = merge_window(ledger, self.snapshot([]), self.opened, self.opened, self.end, 700, 'lighter')
        self.assertEqual(result['funding_usdc'], 0)

    def test_arcus_microseconds_and_duplicate_rows_are_not_lost(self):
        rows = [dict(time=1900_000_000, payment='-.03')]*2
        result, ledger = merge_window(None, self.snapshot(rows, 'arcus'), self.opened,
                                      self.opened, self.end, 100, 'arcus')
        self.assertEqual(result['funding_usdc'], -.06)
        result, _ = merge_window(ledger, self.snapshot(rows, 'arcus'), self.opened,
                                 datetime.fromtimestamp(1880), self.end, 130, 'arcus')
        self.assertEqual(result['funding_usdc'], -.06)

    def test_invalid_evidence_never_produces_complete_incremental_total(self):
        for rows in ([dict(timestamp=999, change='1')], [dict(change='1')],
                     [dict(timestamp=1500, change='NaN')]):
            with self.assertRaises((ValueError, KeyError)):
                merge_window(None, dict(complete=True, rows=rows, funding_usdc=1),
                             self.opened, self.opened, self.end, 100, 'lighter')
        with self.assertRaises(ValueError):
            merge_window(None, dict(rows=[], funding_usdc=1), self.opened,
                         self.opened, self.end, 100, 'lighter')


class FundingSchedulingTests(unittest.TestCase):
    def setUp(self):
        self.cache = {}
        self.reads = ExitFundingReads(threading.Lock(), self.cache)
        self.addCleanup(self.reads.close)
        self.opened = datetime.now()-timedelta(hours=2)

    def entry(self, trader, symbol='BTC', generation=(1, 'long')):
        return (id(trader), symbol, self.opened.isoformat()), trader, symbol, self.opened, generation

    def test_sixty_seconds_of_fast_polling_issue_only_three_reads_per_market(self):
        trader = SimpleNamespace(venue='arcus', reconcile_funding=Mock(
            return_value=dict(complete=True, funding_usdc=0, rows=[])))
        entry = self.entry(trader)
        clock = [100.]
        with patch('src.execution.exit_funding_reads.time.monotonic', side_effect=lambda: clock[0]):
            for tick in range(601):
                clock[0] = 100+tick/10
                self.reads.request([entry], wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding.call_count, 3)
        self.assertGreater(trader.reconcile_funding.call_args.args[1], self.opened)

    def test_quantity_change_immediately_refreshes_without_waiting_for_interval(self):
        trader = SimpleNamespace(venue='arcus', reconcile_funding=Mock(
            return_value=dict(complete=True, funding_usdc=-.1)))
        self.reads.request([self.entry(trader)], wait_seconds=.2)
        self.reads.request([self.entry(trader, generation=(2, 'long'))], wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding.call_count, 2)

    def test_scheduler_never_copies_depth_when_small_forecast_reader_exists(self):
        class Trader:
            venue = 'lighter'
            reconcile_funding = Mock(return_value=dict(complete=True, funding_usdc=0))
            cached_reference_quote = Mock(side_effect=AssertionError('depth must not be copied'))
            def cached_funding_forecast(self, symbol):
                return None
        trader = Trader()
        self.reads.request([self.entry(trader)], wait_seconds=.2)
        trader.cached_reference_quote.assert_not_called()

    def test_reconnect_between_polls_is_detected_from_connection_timestamp(self):
        class Trader:
            venue = 'lighter'
            connected_at = 'first'
            reconcile_funding = Mock(return_value=dict(complete=True, funding_usdc=0))
            def reference_health(self, symbol):
                return dict(connected=True, last_connected_at=self.connected_at)
        trader = Trader()
        self.reads.request([self.entry(trader)], wait_seconds=.2)
        trader.connected_at = 'second'
        self.reads.request([self.entry(trader)], wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding.call_count, 2)

    def test_settlement_boundary_invalidates_pre_settlement_snapshot(self):
        class Trader:
            venue = 'lighter'
            connected = True
            reconcile_funding = Mock(return_value=dict(complete=True, funding_usdc=-.1))
            def cached_reference_quote(self, symbol):
                return dict(funding=dict(observed_at=1000, next_at=1008))
            def reference_health(self, symbol):
                return dict(connected=self.connected)
        trader = Trader()
        clock = [100.]
        entry = self.entry(trader)
        with patch('src.execution.exit_funding_reads.time.monotonic', side_effect=lambda: clock[0]), \
             patch('src.execution.exit_funding_reads.time.time', side_effect=lambda: clock[0]+900):
            self.reads.request([entry], wait_seconds=.2)
            previous = self.cache[entry[0]]
            self.assertTrue(usable_funding(previous, 107.9))
            self.assertFalse(usable_funding(previous, 108.))
            clock[0] = 108.1
            self.reads.request([entry], wait_seconds=.2)
            self.assertEqual(trader.reconcile_funding.call_count, 2)
            self.assertFalse(usable_funding(self.cache[entry[0]], 118.2))
            trader.connected = False
            self.reads.request([entry], wait_seconds=.2)
            trader.connected = True
            self.reads.request([entry], wait_seconds=.2)
            self.assertEqual(trader.reconcile_funding.call_count, 3)

    def test_account_batch_combines_markets_and_failure_does_not_fan_out(self):
        class Trader:
            venue = 'lighter'
            reconcile_funding = Mock()
            reconcile_funding_batch = Mock(return_value=[dict(complete=True, rows=[], funding_usdc=0)]*3)
        trader = Trader()
        entries = [self.entry(trader, symbol) for symbol in ('BTC', 'ETH', 'SOL')]
        self.reads.request(entries, wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding_batch.call_count, 1)
        self.assertTrue(all(key in self.cache for key, *_ in entries))
        trader.reconcile_funding.assert_not_called()
        self.cache.clear()
        trader.reconcile_funding_batch.side_effect = RateLimitError(30)
        self.reads.request(entries, wait_seconds=.2)
        for _ in range(10):
            self.reads.request(entries, wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding_batch.call_count, 2)
        trader.reconcile_funding.assert_not_called()
        self.assertTrue(all(not usable_funding(self.cache[key], 0) for key, *_ in entries))


class LighterFundingBatchTests(unittest.TestCase):
    def adapter(self, rows):
        public, bridge = Mock(), Mock()
        public.get_market.side_effect = lambda symbol, **kw: ({'market_id': {'BTC': 1, 'ETH': 2}[symbol]}, 'now')
        bridge.call.return_value = rows
        return LighterExecutionAdapter(public, bridge, Mock(), 7), public, bridge

    def test_batch_filters_by_both_market_and_each_open_time(self):
        rows = [dict(timestamp=1100, market_id=1, change='-.1'),
                dict(timestamp=1150, market_id=2, change='-.2'),
                dict(timestamp=1250, market_id=2, change='.3')]
        adapter, public, bridge = self.adapter(rows)
        result = adapter.reconcile_funding_batch([
            ('BTC', datetime.fromtimestamp(1000), datetime.fromtimestamp(1300)),
            ('ETH', datetime.fromtimestamp(1200), datetime.fromtimestamp(1300))])
        self.assertEqual([r['funding_usdc'] for r in result], [-.1, .3])
        bridge.call.assert_called_once_with('position_funding', [1, 2], 1000_000, 1300_000)
        public.get_position_funding.assert_not_called()

    def test_batch_rejects_foreign_market_and_invalid_time(self):
        for row in (dict(timestamp=1100, market_id=3, change='1'),
                    dict(timestamp=999, market_id=1, change='1')):
            adapter, _, _ = self.adapter([row])
            with self.assertRaises(ValueError):
                adapter.reconcile_funding_batch([('BTC', datetime.fromtimestamp(1000), datetime.fromtimestamp(1300))])

    def test_batch_network_fallback_stays_batched_and_rejections_never_fallback(self):
        adapter, public, bridge = self.adapter([])
        requests = [('BTC', datetime.fromtimestamp(1000), datetime.fromtimestamp(1300)),
                    ('ETH', datetime.fromtimestamp(1200), datetime.fromtimestamp(1300))]
        bridge.call.side_effect = [TimeoutError(), 'test-read-token']
        public.get_position_funding.return_value = dict(complete=True, rows=[])
        self.assertEqual(len(adapter.reconcile_funding_batch(requests)), 2)
        public.get_position_funding.assert_called_once_with('BTC', 1000_000, 1300_000,
            authorization='test-read-token', market_id=[1, 2])
        public.get_position_funding.reset_mock()
        bridge.call.side_effect = RateLimitError(30)
        with self.assertRaises(RateLimitError):
            adapter.reconcile_funding_batch(requests)
        public.get_position_funding.assert_not_called()

    def test_rest_batch_uses_repeated_parameters_and_header_only_authorization(self):
        requests = []
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json=dict(position_fundings=[], next_cursor=None))
        session = httpx.Client(transport=httpx.MockTransport(respond))
        self.addCleanup(session.close)
        public = LighterApiTrader(session=session, account_index=7)
        self.addCleanup(public.close)
        public.client.rate_limit = Mock()
        result = public.get_position_funding('BTC', 1000, 2000, market_id=[1, 2], authorization='test-read-token')
        self.assertTrue(result['complete'])
        self.assertEqual(requests[0].url.params.get_list('market_ids'), ['1', '2'])
        self.assertEqual(requests[0].headers['Authorization'], 'test-read-token')
        self.assertNotIn('test-read-token', str(requests[0].url))

    def test_transport_passes_market_ids_in_one_authenticated_request(self):
        transport = object.__new__(OfficialSDKTransport)
        transport.account_index = 7
        transport.auth = lambda: 'test-only'
        calls = []
        async def page(**kwargs):
            calls.append(kwargs)
            return dict(code=200, position_fundings=[], next_cursor=None)
        async def read(name, operation):
            return await operation
        transport._sdk_read = read
        transport.sdk = SimpleNamespace(account_api=SimpleNamespace(position_funding=page))
        self.assertEqual(asyncio.run(transport.position_funding([1, 2], 1, 2)), [])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]['market_ids'], [1, 2])
