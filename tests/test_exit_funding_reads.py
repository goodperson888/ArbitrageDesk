"""Offline regressions for stalled funding, authorization and diagnostics."""
import asyncio
from datetime import datetime, timedelta
import json
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import httpx

from src.common.market_data import PublicClient, MarketDataError
from src.common.rate_limit import RateLimitError
from src.execution.exit_funding_reads import ExitFundingReads
from src.execution.read_trace import ReadTrace, read_phase, track_read
from src.lighter.api_trader import LighterApiTrader
from src.lighter.execution import LighterExecutionAdapter, OfficialSDKTransport, SDKLoop


class FundingReadTests(unittest.TestCase):
    def setUp(self):
        self.cache = {}
        self.reads = ExitFundingReads(threading.Lock(), self.cache)
        self.addCleanup(self.reads.close)
        self.opened = datetime.now()

    def entry(self, trader, symbol='BTC'):
        return ((id(trader), symbol, self.opened.isoformat()), trader, symbol, self.opened)

    def test_stuck_position_does_not_block_other_position_or_duplicate_reads(self):
        release, started = threading.Event(), threading.Event()
        def read(symbol, *args):
            if symbol == 'SLOW':
                started.set()
                with read_phase('funding_sdk', 'lighter'):
                    release.wait(2)
            return {'complete': True, 'funding_usdc': -.01}
        trader = SimpleNamespace(venue='lighter', reconcile_funding=Mock(side_effect=read))
        slow, fast = self.entry(trader, 'SLOW'), self.entry(trader, 'FAST')
        try:
            self.reads.request([slow])
            self.assertTrue(started.wait(1))
            before = time.monotonic()
            for _ in range(10):
                self.reads.request([slow])
            self.reads.request([fast], wait_seconds=.2)
            self.assertLess(time.monotonic()-before, .3)
            self.assertEqual(self.cache[fast[0]][1]['funding_usdc'], -.01)
            self.assertNotIn(slow[0], self.cache)
            self.assertEqual(trader.reconcile_funding.call_count, 2)
            details = self.reads.diagnostics()['active']
            self.assertEqual(details[0]['symbol'], 'SLOW')
            self.assertEqual(details[0]['stages'][0]['stage'], 'funding_sdk')
        finally:
            release.set()

    def test_stuck_venue_cannot_consume_other_venues_capacity(self):
        release = threading.Event()
        def slow(*args):
            release.wait(2)
            return None
        a = SimpleNamespace(venue='lighter', reconcile_funding=Mock(side_effect=slow))
        b = SimpleNamespace(venue='arcus', reconcile_funding=Mock(
            return_value={'complete': True, 'funding_usdc': 0}))
        try:
            self.reads.request([self.entry(a, str(i)) for i in range(20)])
            self.assertEqual(len(self.reads.jobs), 4)
            other = self.entry(b)
            self.reads.request([other], wait_seconds=.2)
            self.assertIn(other[0], self.cache)
            self.assertEqual(len(self.reads.jobs), 4)
        finally:
            release.set()

    def test_failed_reads_are_cached_without_secrets_and_retry_after_expiry(self):
        trader = SimpleNamespace(venue='lighter', reconcile_funding=Mock(
            side_effect=httpx.ReadTimeout('private-key-must-not-appear')))
        entry = self.entry(trader)
        for _ in range(5):
            self.reads.request([entry], wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding.call_count, 1)
        self.assertNotIn('private-key', json.dumps(self.reads.diagnostics()))
        self.cache[entry[0]] = (time.monotonic()-16, None, time.monotonic()-16)
        self.reads.retry_after[entry[0]] = time.monotonic()-1
        self.reads.request([entry], wait_seconds=.2)
        self.assertEqual(trader.reconcile_funding.call_count, 2)

    def test_refresh_starts_before_expiry_without_discarding_or_duplicating_old_result(self):
        release, started = threading.Event(), threading.Event()
        clock = [129.9]
        def read(*args):
            started.set(); release.wait(2)
            return {'complete': True, 'funding_usdc': -.02}
        trader = SimpleNamespace(venue='lighter', reconcile_funding=Mock(side_effect=read))
        entry = self.entry(trader)
        previous = (101., {'complete': True, 'funding_usdc': -.01}, 100.)
        self.cache[entry[0]] = previous
        try:
            with patch('src.execution.exit_funding_reads.time.monotonic', side_effect=lambda: clock[0]):
                self.reads.request([entry])
                trader.reconcile_funding.assert_not_called()
                clock[0] = 130.1
                self.reads.request([entry])
                self.assertTrue(started.wait(1))
                future = self.reads.jobs[entry[0]][0]
                for _ in range(10):
                    self.reads.request([entry])
                self.assertIs(self.cache[entry[0]], previous)
                self.assertEqual(trader.reconcile_funding.call_count, 1)
                clock[0] = 131.5
                release.set(); future.result(1)
                self.assertEqual(self.cache[entry[0]][1]['funding_usdc'], -.02)
                self.assertEqual(self.cache[entry[0]][2], 130.1)
        finally:
            release.set()

    def test_refresh_failure_keeps_valid_old_result_and_backs_off(self):
        clock = [130.]
        trader = SimpleNamespace(venue='lighter', reconcile_funding=Mock(side_effect=TimeoutError()))
        entry = self.entry(trader)
        previous = (100.1, {'complete': True, 'funding_usdc': .01}, 100.)
        self.cache[entry[0]] = previous
        with patch('src.execution.exit_funding_reads.time.monotonic', side_effect=lambda: clock[0]):
            self.reads.request([entry], wait_seconds=.2)
            self.assertIs(self.cache[entry[0]], previous)
            clock[0] = 144.9
            for _ in range(10):
                self.reads.request([entry])
            self.assertEqual(trader.reconcile_funding.call_count, 1)
            clock[0] = 145.1
            self.reads.request([entry], wait_seconds=.2)
            self.assertEqual(trader.reconcile_funding.call_count, 2)
            self.assertIs(self.cache[entry[0]], previous)
            clock[0] = 190.1
            self.reads.request([entry], wait_seconds=.2)
            self.assertIsNone(self.cache[entry[0]][1])

    def test_incomplete_result_preserves_usable_funding_and_does_not_spin(self):
        clock = [130.1]
        trader = SimpleNamespace(venue='lighter', reconcile_funding=Mock(
            return_value={'complete': False, 'funding_usdc': 0}))
        entry = self.entry(trader)
        previous = (102., {'complete': True, 'funding_usdc': .01}, 100.)
        self.cache[entry[0]] = previous
        with patch('src.execution.exit_funding_reads.time.monotonic', side_effect=lambda: clock[0]):
            self.reads.request([entry], wait_seconds=.2)
            self.assertEqual(trader.reconcile_funding.call_count, 1)
            self.assertIs(self.cache[entry[0]], previous)
            self.assertTrue(self.reads.diagnostics()['failures'])
            for _ in range(10):
                self.reads.request([entry])
            self.assertEqual(trader.reconcile_funding.call_count, 1)

    def test_submission_uses_old_fresh_result_without_refresh_and_rejects_expired_funding(self):
        from src.strategy.profit_exit import ProfitExitMixin
        from src.execution.position_monitor import PositionReadUnavailable
        strategy = ProfitExitMixin()
        trader = SimpleNamespace(venue='lighter', reconcile_funding=Mock())
        strategy.variational_trader = strategy.lighter_trader = trader
        strategy._exit_funding_lock = self.reads.lock
        strategy._exit_funding_cache = self.cache
        strategy._exit_funding_reads = self.reads
        entry = self.entry(trader)
        self.cache[entry[0]] = (101., {'complete': True, 'funding_usdc': .01}, 100.)
        position = SimpleNamespace(symbol='BTC', open_time=self.opened)
        with patch('src.strategy.profit_exit.time.monotonic', return_value=189.9):
            self.assertEqual(strategy._single_exit_funding(position, allow_refresh=False),
                             {'variational': .01, 'lighter': .01})
        with patch('src.strategy.profit_exit.time.monotonic', return_value=190.1):
            with self.assertRaises(PositionReadUnavailable):
                strategy._single_exit_funding(position, allow_refresh=False)
        trader.reconcile_funding.assert_not_called()

    def test_observation_age_is_not_renewed_and_closed_reader_does_not_publish_late_result(self):
        release, started = threading.Event(), threading.Event()
        def slow(*args):
            started.set(); release.wait(2)
            return {'complete': True, 'funding_usdc': 0}
        trader = SimpleNamespace(venue='arcus', reconcile_funding=slow)
        entry = self.entry(trader)
        self.reads.request([entry]); self.assertTrue(started.wait(1))
        future = self.reads.jobs[entry[0]][0]
        self.reads.close(); release.set(); future.result(1)
        self.assertEqual(self.cache, {})
        self.reads.request([entry]); self.assertEqual(self.reads.jobs, {})

    def test_trace_parallel_stages_are_local_and_do_not_change_trading_state(self):
        trace = ReadTrace('account', 'BTC', 'lighter')
        with track_read(trace), read_phase('account_rest', 'lighter'):
            self.assertEqual(trace.snapshot()['stages'][0]['stage'], 'account_rest')
        self.assertEqual(trace.snapshot()['stages'], [])

    def test_slow_success_does_not_renew_funding_coverage_to_completion_time(self):
        clock = [100.]
        def read(*args):
            clock[0] = 106.
            return {'complete': True, 'funding_usdc': .01}
        trader = SimpleNamespace(venue='arcus', reconcile_funding=read)
        entry = self.entry(trader)
        with patch('src.execution.exit_funding_reads.time.monotonic', side_effect=lambda: clock[0]):
            self.reads.request([entry], wait_seconds=.2)
        completed, _, observed = self.cache[entry[0]]
        self.assertEqual(completed-observed, 6)

    def test_failed_stage_is_recorded_without_exception_payload(self):
        def read(*args):
            with read_phase('funding_rest', 'arcus'):
                raise RuntimeError('token=secret')
        trader = SimpleNamespace(venue='arcus', reconcile_funding=read)
        self.reads.request([self.entry(trader)], wait_seconds=.2)
        failure = self.reads.diagnostics()['failures'][0]
        self.assertEqual(failure['stage'], {'stage': 'funding_rest', 'venue': 'arcus'})
        self.assertNotIn('secret', json.dumps(failure))


class FundingAuthorizationTests(unittest.TestCase):
    def adapter(self):
        public, bridge = Mock(), Mock()
        public.get_market.return_value = ({'market_id': 1}, 'now')
        public.get_position_funding.return_value = {
            'complete': True, 'rows': [], 'fetched_at': 'now'}
        def call(name, *args):
            if name == 'position_funding':
                raise TimeoutError()
            if name == 'funding_auth':
                return 'test-read-token'
            raise AssertionError('unexpected SDK call')
        bridge.call.side_effect = call
        return LighterExecutionAdapter(public, bridge, Mock(), 7), public, bridge

    def test_sdk_transport_failure_falls_back_with_authorization_and_same_market(self):
        adapter, public, bridge = self.adapter()
        start, end = datetime.now()-timedelta(hours=1), datetime.now()
        result = adapter.reconcile_funding('BTC', start, end)
        self.assertEqual(result['funding_usdc'], 0)
        args = public.get_position_funding.call_args
        self.assertEqual(args.kwargs, {'authorization': 'test-read-token', 'market_id': 1})
        self.assertEqual([c.args[0] for c in bridge.call.call_args_list], ['position_funding', 'funding_auth'])
        public.place_order.assert_not_called()

    def test_rate_limit_or_exchange_rejection_never_switches_transport(self):
        adapter, public, bridge = self.adapter()
        for error in (RateLimitError(3), SimpleSDKError(429), SimpleSDKError(401)):
            bridge.call.side_effect = error
            with self.assertRaises(type(error)):
                adapter.reconcile_funding('BTC', datetime.now(), datetime.now())
            public.get_position_funding.assert_not_called()

    def test_missing_authorization_never_issues_unauthenticated_fallback(self):
        adapter, public, bridge = self.adapter()
        bridge.call.side_effect = [TimeoutError(), None]
        with self.assertRaisesRegex(ValueError, '授权不可用'):
            adapter.reconcile_funding('BTC', datetime.now(), datetime.now())
        public.get_position_funding.assert_not_called()

    def test_fallback_token_is_header_only_and_does_not_enter_cache_or_diagnostics(self):
        requests = []
        def respond(request):
            requests.append(request)
            return httpx.Response(200, json={'code': 200, 'position_fundings': [], 'next_cursor': None})
        session = httpx.Client(transport=httpx.MockTransport(respond))
        self.addCleanup(session.close)
        public = LighterApiTrader(session=session, account_index=7)
        public.client.rate_limit = Mock()
        result = public.get_position_funding('BTC', 1, 2, authorization='test-read-token', market_id=1)
        self.assertTrue(result['complete'])
        self.assertEqual(requests[0].headers['Authorization'], 'test-read-token')
        self.assertNotIn('test-read-token', str(requests[0].url))
        self.assertNotIn('test-read-token', str(public.client._cache))
        self.assertLessEqual(requests[0].extensions['timeout']['read'], 2)

    def test_fallback_partial_pages_and_expired_budget_remain_unknown(self):
        public = LighterApiTrader(session=Mock(), account_index=7)
        public.client.get = Mock(return_value=({'code': 200, 'position_fundings': [], 'next_cursor': 'more'}, 'now'))
        with patch('src.lighter.api_trader.time.monotonic', side_effect=[0, 0, 5]):
            with self.assertRaisesRegex(MarketDataError, '资金费读取超时'):
                public.get_position_funding('BTC', 1, 2, authorization='test', market_id=1)
        self.assertEqual(public.client.get.call_count, 1)

    def test_sdk_funding_deadline_cannot_wait_for_twenty_slow_pages(self):
        sdk = Mock()
        clock = [0]
        sdk.create_auth_token_with_expiry.return_value = ('test', None)
        async def page(**kwargs):
            clock[0] = 3
            return {'code': 200, 'position_fundings': [], 'next_cursor': 'more'}
        sdk.account_api.position_funding = Mock(side_effect=page)
        transport = OfficialSDKTransport(sdk, 7, 1)
        with patch('src.lighter.execution.time.monotonic', side_effect=lambda: clock[0]):
            with self.assertRaises(TimeoutError):
                asyncio.run(transport.position_funding(1, 1, 2))

    def test_sdk_loop_cancels_timed_out_funding_read_on_python39_too(self):
        from concurrent.futures import TimeoutError as FutureTimeoutError
        async def read():
            return []
        coroutine = read()
        self.addCleanup(coroutine.close)
        loop = SDKLoop.__new__(SDKLoop)
        loop.loop = Mock()
        loop.transport = SimpleNamespace(position_funding=lambda *args: coroutine)
        future = Mock()
        future.result.side_effect = FutureTimeoutError()
        with patch('src.lighter.execution.asyncio.run_coroutine_threadsafe', return_value=future):
            with self.assertRaises(FutureTimeoutError):
                loop.call('position_funding', 1, 1, 2)
        future.result.assert_called_once_with(3)
        future.cancel.assert_called_once_with()


class SimpleSDKError(Exception):
    def __init__(self, status):
        self.status = status
