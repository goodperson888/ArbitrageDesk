"""Stalled account pools recover without resubmitting requests or closing readers."""
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import httpx

from src.arcus.account_transport import AccountReadTransport
from src.arcus.execution import ArcusClient
from src.execution.telemetry import safe_reason


class AccountTransportTests(unittest.TestCase):
    def make_transport(self, *clients):
        factory = patch('src.arcus.account_transport.httpx.Client', side_effect=clients)
        self.factory = factory.start()
        self.addCleanup(factory.stop)
        transport = AccountReadTransport('http://proxy.invalid:80')
        self.addCleanup(transport.close)
        return transport

    def fail(self, transport, count=1):
        for _ in range(count):
            with self.assertRaises(httpx.PoolTimeout):
                transport.get('https://fixture.invalid/v1/positions')

    def test_three_timeouts_replace_pool_for_next_read_without_inline_retry(self):
        old, new = Mock(), Mock()
        old.get.side_effect = httpx.PoolTimeout('private URL must not be logged')
        new.get.return_value = httpx.Response(200, json={'positions': []})
        transport = self.make_transport(old, new)
        with self.assertLogs('src.arcus.account_transport', level='WARNING') as logs:
            self.fail(transport, 3)
        self.assertNotIn('private URL', '\n'.join(logs.output))
        self.assertEqual(old.get.call_count, 3)
        new.get.assert_not_called()
        old.close.assert_called_once()
        self.assertIs(transport.get('https://fixture.invalid/v1/positions'), new.get.return_value)
        self.assertTrue(all(c.kwargs['trust_env'] is False for c in self.factory.call_args_list))

    def test_rebuild_is_limited_to_once_per_fifteen_seconds(self):
        old, new, third = Mock(), Mock(), Mock()
        for client in (old, new):
            client.get.side_effect = httpx.PoolTimeout('blocked')
        transport = self.make_transport(old, new, third)
        with patch('src.arcus.account_transport.time.monotonic', return_value=0):
            self.fail(transport, 3)
        with patch('src.arcus.account_transport.time.monotonic', return_value=14):
            self.fail(transport, 4)
        self.assertEqual(self.factory.call_count, 2)
        with patch('src.arcus.account_transport.time.monotonic', return_value=15):
            self.fail(transport)
        self.assertEqual(self.factory.call_count, 3)

    def test_responses_and_other_errors_reset_consecutive_pool_failures(self):
        old = Mock()
        blocked = httpx.PoolTimeout('blocked')
        old.get.side_effect = [blocked, blocked, httpx.Response(503), blocked, blocked,
                               httpx.ConnectTimeout('network'), blocked, blocked,
                               httpx.Response(429, headers={'Retry-After': '93'})]
        transport = self.make_transport(old)
        self.fail(transport, 2)
        self.assertEqual(transport.get('/account').status_code, 503)
        self.fail(transport, 2)
        with self.assertRaises(httpx.ConnectTimeout):
            transport.get('/account')
        self.fail(transport, 2)
        self.assertEqual(transport.get('/account').headers['Retry-After'], '93')
        self.assertEqual(self.factory.call_count, 1)

    def test_failed_rebuild_preserves_original_failure_and_cooldown(self):
        old = Mock()
        old.get.side_effect = httpx.PoolTimeout('original')
        transport = self.make_transport(old, ValueError('secret proxy address'))
        with patch('src.arcus.account_transport.time.monotonic', return_value=0):
            with self.assertLogs('src.arcus.account_transport', level='WARNING') as logs:
                self.fail(transport, 3)
            self.fail(transport)
        self.assertNotIn('secret proxy', '\n'.join(logs.output))
        self.assertEqual(self.factory.call_count, 2)
        old.close.assert_not_called()

    def test_rebuild_does_not_close_another_inflight_request(self):
        old, new = Mock(), Mock()
        entered, release = threading.Event(), threading.Event()
        def get(url):
            if url == '/held':
                entered.set()
                if not release.wait(3):
                    raise AssertionError('reader not released')
                return httpx.Response(200)
            raise httpx.PoolTimeout('blocked')
        old.get.side_effect = get
        transport = self.make_transport(old, new)
        with ThreadPoolExecutor(1) as executor:
            held = executor.submit(transport.get, '/held')
            try:
                self.assertTrue(entered.wait(1))
                self.fail(transport, 3)
                old.close.assert_not_called()
                transport.get('/new')
                new.get.assert_called_once_with('/new')
            finally:
                release.set()
            self.assertEqual(held.result().status_code, 200)
        old.close.assert_called_once()
        transport.close()
        new.close.assert_called_once()

    def test_shutdown_waits_for_readers_and_does_not_rebuild_or_reopen(self):
        old = Mock()
        entered, release = threading.Event(), threading.Event()
        def get(*args):
            entered.set()
            if not release.wait(3):
                raise AssertionError('reader not released')
            raise httpx.PoolTimeout('closed read')
        old.get.side_effect = get
        transport = self.make_transport(old)
        with ThreadPoolExecutor(1) as executor:
            held = executor.submit(transport.get, '/held')
            try:
                self.assertTrue(entered.wait(1))
                transport.close()
                old.close.assert_not_called()
                with self.assertRaisesRegex(RuntimeError, 'closed'):
                    transport.get('/new')
            finally:
                release.set()
            with self.assertRaises(httpx.PoolTimeout):
                held.result()
        transport.close()
        old.close.assert_called_once()
        self.assertEqual(self.factory.call_count, 1)

    def test_concurrent_old_pool_failures_only_create_one_replacement(self):
        old, new = Mock(), Mock()
        barrier = threading.Barrier(6)
        def get(*args):
            barrier.wait(timeout=3)
            raise httpx.PoolTimeout('old generation')
        old.get.side_effect = get
        transport = self.make_transport(old, new)
        with ThreadPoolExecutor(6) as executor:
            futures = [executor.submit(transport.get, '/positions') for _ in range(6)]
            for future in futures:
                with self.assertRaises(httpx.PoolTimeout):
                    future.result(timeout=4)
        self.assertEqual(self.factory.call_count, 2)
        old.close.assert_called_once()
        new.get.assert_not_called()

    def test_account_recovery_still_obeys_shared_rate_limit(self):
        public, old, new = Mock(), Mock(), Mock()
        with patch('src.arcus.execution.httpx.Client', side_effect=[public, old, new]):
            client = ArcusClient('test', 0, '01'*32, base_url='https://fixture.invalid')
            try:
                old.get.side_effect = httpx.PoolTimeout('blocked')
                new.get.return_value = httpx.Response(200, json={'positions': []},
                    request=httpx.Request('GET', 'https://fixture.invalid/v1/positions'))
                client.rate_limit = Mock()
                for at in (10, 15, 20):
                    with patch('src.arcus.execution.time.monotonic', return_value=at):
                        with self.assertRaises(httpx.PoolTimeout):
                            client.positions()
                from src.common.rate_limit import RateLimitError
                client.rate_limit.check.side_effect = RateLimitError(93)
                with patch('src.arcus.execution.time.monotonic', return_value=21):
                    with self.assertRaises(RateLimitError):
                        client.positions()
                new.get.assert_not_called()
                client.rate_limit.check.side_effect = None
                with patch('src.arcus.execution.time.monotonic', return_value=25):
                    self.assertEqual(client.positions(), {'positions': []})
                public.get.assert_not_called()
                self.assertEqual(client.rate_limit.check.call_count, 5)
            finally:
                client.close()

    def test_service_unavailable_reason_is_actionable_and_does_not_expose_url(self):
        response = httpx.Response(503, request=httpx.Request('GET',
            'https://fixture.invalid/account?secret=private'))
        with self.assertRaises(httpx.HTTPStatusError) as raised:
            response.raise_for_status()
        reason = safe_reason(raised.exception)
        from src.common.market_data import MarketDataError
        self.assertEqual(reason, safe_reason(MarketDataError('行情请求失败: HTTP 503')))
        self.assertIn('可能正在维护', reason)
        self.assertNotIn('secret', reason)
        self.assertNotIn('fixture', reason)
