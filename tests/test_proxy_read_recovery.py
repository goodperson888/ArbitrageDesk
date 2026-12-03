"""Only a verified working direct route may suppress the configured proxy."""
import unittest
from unittest.mock import Mock, patch

import httpx

from src.common.market_data import PublicClient, MarketDataError


class ProxyReadRecoveryTests(unittest.TestCase):
    def client(self, proxied, direct):
        primary = httpx.Client(transport=httpx.MockTransport(proxied))
        alternate = httpx.Client(transport=httpx.MockTransport(direct))
        self.addCleanup(primary.close)
        self.addCleanup(alternate.close)
        client = PublicClient('https://fixture.invalid', session=primary, proxy_url='http://localhost:7890')
        client._direct_session = alternate
        client.rate_limit = Mock()
        client.read_gateway = Mock()
        return client

    def test_failed_direct_fallback_does_not_disable_working_proxy_for_next_read(self):
        counts = dict(proxy=0, direct=0)
        def proxy(request):
            counts['proxy'] += 1
            if counts['proxy'] == 1:
                raise httpx.ConnectTimeout('proxy briefly unavailable')
            return httpx.Response(200, json=dict(code=200, accounts=[]))
        def direct(request):
            counts['direct'] += 1
            raise httpx.ConnectTimeout('direct unreachable')
        client = self.client(proxy, direct)
        with patch('src.common.market_data.time.sleep'):
            with self.assertRaises(MarketDataError):
                client.get('/account', ttl=0, request_timeout=3)
            self.assertEqual(client._proxy_failed_until, 0)
            self.assertEqual(client.get('/account', ttl=0, request_timeout=3)[0]['accounts'], [])
        self.assertEqual(counts, dict(proxy=2, direct=1))

    def test_preferred_direct_failure_restores_proxy_on_next_scheduled_read(self):
        proxy = Mock(return_value=httpx.Response(200, json=dict(code=200)))
        direct = Mock(side_effect=httpx.ConnectTimeout('unreachable'))
        client = self.client(proxy, direct)
        with patch('src.common.market_data.time.monotonic', return_value=100), \
             patch('src.common.market_data.time.sleep'):
            client._proxy_failed_until = 150
            with self.assertRaises(MarketDataError):
                client.get('/account', ttl=0)
            self.assertEqual(client._proxy_failed_until, 0)
            client.get('/account', ttl=0)
        self.assertEqual(direct.call_count, 2)  # existing maximum attempts retained
        proxy.assert_called_once()

    def test_successful_direct_failover_keeps_fixed_cooldown_and_then_reprobes_proxy(self):
        proxy = Mock(side_effect=[httpx.ConnectTimeout('temporary'), httpx.Response(200,json=dict(code=200))])
        direct = Mock(side_effect=lambda request: httpx.Response(200, json=dict(code=200)))
        client = self.client(proxy, direct)
        clock = [100.]
        with patch('src.common.market_data.time.monotonic', side_effect=lambda: clock[0]), \
             patch('src.common.market_data.time.sleep'):
            client.get('/account', ttl=0)
            self.assertEqual(client._proxy_failed_until, 160)
            clock[0] = 120
            client.get('/account', ttl=0)
            self.assertEqual(client._proxy_failed_until, 160)
            clock[0] = 161
            client.get('/account', ttl=0)
            self.assertEqual(client._proxy_failed_until, 0)
        self.assertEqual(proxy.call_count, 2)
        self.assertEqual(direct.call_count, 2)

    def test_invalid_direct_payload_does_not_become_preferred_route(self):
        proxy = Mock(side_effect=httpx.ConnectTimeout('temporary'))
        direct = Mock(return_value=httpx.Response(200, json=dict(code=400)))
        client = self.client(proxy, direct)
        with patch('src.common.market_data.time.sleep'), self.assertRaises(MarketDataError):
            client.get('/account', ttl=0)
        self.assertEqual(client._proxy_failed_until, 0)

    def test_exchange_rejection_is_never_retried_via_another_route(self):
        for status in (401, 403, 405, 429):
            with self.subTest(status=status):
                proxy = Mock(return_value=httpx.Response(status, json=dict(error='rejected')))
                direct = Mock(side_effect=AssertionError('must not bypass exchange rejection'))
                client = self.client(proxy, direct)
                with self.assertRaises(MarketDataError):
                    client.get('/account', ttl=0)
                self.assertEqual(client._proxy_failed_until, 0)
                proxy.assert_called_once()
                direct.assert_not_called()
