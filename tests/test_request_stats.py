"""Evidence is bounded, asynchronous and cannot authorize/block an order."""
import asyncio
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import httpx

from src.common import request_stats as stats
from src.common.rate_limit import RateLimitGate, RateLimitError
from src.common.market_data import PublicClient
from src.arcus.execution import ArcusClient
from src.lighter.execution import OfficialSDKTransport
from src.execution.read_trace import ReadTrace, track_read


class RequestStatsTests(unittest.TestCase):
    def test_gateway_challenge_is_distinct_from_ordinary_405_and_429(self):
        from src.common.read_gateway import GatewayChallengeError
        a = self.stats.begin('/api/v1/account')
        self.stats.finish(a, 405, GatewayChallengeError())
        b = self.stats.begin('position_funding', source='sdk_call')
        error = RuntimeError('SECRET_BODY')
        error.headers = {'X-Amzn-Waf-Action': 'captcha'}
        self.stats.finish(b, 405, error)
        c = self.stats.begin('/other')
        self.stats.finish(c, 405, None)
        snap = self.stats.snapshot()
        self.assertEqual(snap['windows']['60']['http_captcha'], 2)
        self.assertEqual(snap['windows']['60']['http_429'], 0)
        self.assertEqual(snap['windows']['60']['counts']['other|other|rest|http_4xx'], 1)
        self.assertNotIn('SECRET', json.dumps(snap))
        stats.persist(self.stats)
        saved = json.loads(self.path.with_suffix('.gateway-incidents.json').read_text())
        self.assertEqual([item['trigger_endpoint'] for item in saved], ['account', 'funding'])
        self.assertTrue(all(item['kind'] == 'gateway_challenge' for item in saved))
        self.assertTrue(saved[-1]['peer_snapshots'])
        self.assertFalse(self.path.with_suffix('.rate-incidents.json').exists())
        self.assertFalse(self.stats.incidents)

    def test_mixed_rejections_keep_distinct_bounded_reports_and_retry_failed_background_write(self):
        from src.common.read_gateway import GatewayChallengeError
        self.stats.rejected(5, 0)
        token = self.stats.begin('/api/v1/account')
        self.stats.finish(token, 405, GatewayChallengeError())
        with patch.object(stats, '_atomic', side_effect=OSError('disk unavailable')):
            with self.assertRaises(OSError):
                stats.persist(self.stats)
        self.assertEqual(len(self.stats.incidents), 2)
        stats.persist(self.stats)
        rate = json.loads(self.path.with_suffix('.rate-incidents.json').read_text())
        gateway = json.loads(self.path.with_suffix('.gateway-incidents.json').read_text())
        self.assertEqual(len(rate), 1)
        self.assertEqual(len(gateway), 1)
        self.assertEqual(gateway[0]['observed']['windows']['60']['requests_started'], 1)

    def test_public_captcha_records_actual_request_once_and_shared_pause_sends_nothing(self):
        from src.common.read_gateway import ReadGateway, GatewayChallengeError
        transport = Mock()
        transport.get.return_value = httpx.Response(405, headers={'x-amzn-waf-action': 'captcha'},
            request=httpx.Request('GET', 'https://fixture.invalid/api/v1/account'))
        client = PublicClient('https://fixture.invalid', session=transport)
        client.rate_limit = RateLimitGate('https://fixture.invalid', self.tmp.name)
        client.read_gateway = ReadGateway(client.rate_limit.path)
        with patch.object(stats, 'collector', return_value=self.stats), patch.object(stats, '_atomic') as write:
            with self.assertRaises(GatewayChallengeError):
                client.get('/api/v1/account', ttl=0)
            with self.assertRaises(GatewayChallengeError):
                client.get('/api/v1/orderBookOrders', ttl=0)
            write.assert_not_called()  # Diagnostic reports are background-only.
        transport.get.assert_called_once()
        self.assertEqual(self.stats.snapshot()['windows']['60']['http_captcha'], 1)
        self.assertEqual(self.stats.snapshot()['windows']['60']['requests_started'], 1)
        self.assertEqual(len(self.stats.incidents), 1)

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/'origin.json'
        self.stats = stats.RequestStats(self.path)

    def test_windows_measure_concurrent_requests_and_expire_without_growing(self):
        with patch.object(stats, '_monotonic', return_value=10):
            a = self.stats.begin('/v1/positions')
            b = self.stats.begin('/v1/positions')
            self.stats.finish(a, 429, None)
            self.stats.finish(b, None, httpx.PoolTimeout('secret url'))
            snap = self.stats.snapshot()
        self.assertEqual(snap['active'], 0)
        self.assertEqual(snap['windows']['10']['peak_in_flight'], 2)
        counts = snap['windows']['10']['counts']
        self.assertEqual(counts['positions|other|rest|started'], 2)
        self.assertEqual(counts['positions|other|rest|http_429'], 1)
        self.assertEqual(counts['positions|other|rest|pool_timeout'], 1)
        with patch.object(stats, '_monotonic', return_value=21):
            self.assertFalse(self.stats.snapshot()['windows']['10']['counts'])
            self.assertTrue(self.stats.snapshot()['windows']['60']['counts'])
        for i in range(150):
            with patch.object(stats, '_monotonic', return_value=100+i):
                self.stats.event('local_cooldown')
        self.assertLessEqual(len(self.stats.buckets), 120)

    def test_request_payloads_queries_and_exception_text_are_never_saved(self):
        with patch.object(stats, 'collector', return_value=self.stats):
            with track_read(ReadTrace('account', 'SECRET_SYMBOL', 'arcus')):
                with stats.request(self.path, '/v1/positions?address=SECRET_ADDRESS') as result:
                    result[0] = 429
            with self.assertRaises(httpx.ConnectTimeout):
                with stats.request(self.path, '/v1/order/SECRET_ID'):
                    raise httpx.ConnectTimeout('SECRET_KEY')
            stats.event(self.path, 'private_ws_connect')
            stats.event(self.path, 'SECRET_EVENT')
            stats.rejected(self.path, 118, 60)
        stats.persist(self.stats)
        output = ''.join(p.read_text() for p in Path(self.tmp.name).glob('*.json'))
        self.assertNotIn('SECRET_', output)
        self.assertIn('position_account', output)
        report = json.loads(self.path.with_suffix('.rate-incidents.json').read_text())[-1]
        self.assertEqual(report['cooldown_seconds'], 118)
        self.assertEqual(report['server_retry_after_seconds'], 60)
        self.assertTrue(report['peer_snapshots'])
        self.assertFalse(self.stats.incidents)

    def test_no_synchronous_persistence_or_network_changes_on_diagnostic_failure(self):
        with patch.object(stats, 'collector', return_value=self.stats), \
                patch.object(stats, '_atomic') as write:
            with stats.request(self.path, '/v1/account'):
                pass
            stats.rejected(self.path, 5, 0)
            write.assert_not_called()
        with patch.object(stats, 'collector', side_effect=OSError('disk full')):
            with stats.request(self.path, '/v1/account'):
                pass
            with self.assertRaisesRegex(ValueError, 'original'):
                with stats.request(self.path, '/v1/account'):
                    raise ValueError('original')
            stats.event(self.path, 'local_cooldown')
            stats.rejected(self.path, 5, 0)

    def test_real_429_local_cooldown_and_restart_remain_distinct(self):
        gate = RateLimitGate('https://fixture.invalid', self.tmp.name)
        sample = stats.RequestStats(gate.path)
        response = httpx.Response(429, headers={'Retry-After': '93'},
                                 request=httpx.Request('GET', 'https://fixture.invalid/v1/positions'))
        with patch.object(stats, 'collector', return_value=sample):
            with stats.request(gate.path, '/v1/positions') as result:
                result[0] = response.status_code
            with self.assertRaises(RateLimitError):
                gate.reject(response)
            restarted = RateLimitGate('https://fixture.invalid', self.tmp.name)
            for _ in range(3):
                with self.assertRaises(RateLimitError):
                    restarted.check()
        counts = sample.snapshot()['windows']['10']['counts']
        self.assertEqual(counts['positions|other|rest|http_429'], 1)
        self.assertEqual(counts['event|local_cooldown'], 3)
        self.assertEqual(len(sample.incidents), 1)

    def test_other_process_snapshots_have_explicit_sample_age(self):
        peer = self.stats.snapshot()
        peer['pid'] = 999999
        peer['sampled_at'] -= 20
        stats._atomic(self.path.with_suffix('.requests.999999.json'), peer)
        self.stats.rejected(5, 0)
        stats.persist(self.stats)
        report = json.loads(self.path.with_suffix('.rate-incidents.json').read_text())[-1]
        saved = next(item for item in report['peer_snapshots'] if item['pid'] == 999999)
        self.assertGreaterEqual(saved['snapshot_age_seconds'], 20)

    def test_quota_header_allowlist_and_failed_background_write_keep_evidence(self):
        self.stats.rejected(118, 0, {'X-RateLimit-Limit': '100', 'X-RateLimit-Remaining': '0',
                                  'X-RateLimit-Reset': 'SECRET', 'Authorization': 'SECRET'},
                            '/v1/bbo/SECRET_SYMBOL')
        with patch.object(stats, '_atomic', side_effect=OSError('disk full')):
            with self.assertRaises(OSError):
                stats.persist(self.stats)
        self.assertEqual(len(self.stats.incidents), 1)
        stats.persist(self.stats)
        report = json.loads(self.path.with_suffix('.rate-incidents.json').read_text())[-1]
        self.assertEqual(report['trigger_endpoint'], 'reference')
        self.assertEqual(report['quota_headers'], {'X-RateLimit-Limit': 100, 'X-RateLimit-Remaining': 0})
        self.assertNotIn('SECRET', json.dumps(report))

    def test_retention_bounds_restart_snapshots_and_incidents(self):
        for i in range(30):
            stats._atomic(self.path.with_suffix('.requests.'+str(i)+'.json'), self.stats.snapshot())
        self.stats.rejected(5, 0)
        stats.persist(self.stats)
        self.assertLessEqual(len(list(Path(self.tmp.name).glob('*.requests.*.json'))), 24)
        report_path = self.path.with_suffix('.rate-incidents.json')
        stats._atomic(report_path, [{'old': True}]*20)
        self.stats.rejected(5, 0)
        stats.persist(self.stats)
        self.assertLessEqual(len(json.loads(report_path.read_text())), 12)
        known = stats.RequestStats(Path(self.tmp.name)/(hashlib.sha256(b'api.arcus.xyz').hexdigest()[:24]+'.json'))
        self.assertEqual(known.snapshot()['platform'], 'arcus')

    def test_http_cache_hits_and_local_rejection_do_not_count_as_network_requests(self):
        transport = Mock()
        transport.get.return_value = httpx.Response(200, json={'ok': True},
                    request=httpx.Request('GET', 'https://fixture.invalid/v1/positions'))
        client = PublicClient('https://fixture.invalid', session=transport)
        client.rate_limit = RateLimitGate('https://fixture.invalid', self.tmp.name)
        with patch.object(stats, 'collector', return_value=self.stats):
            client.get('/v1/positions')
            client.get('/v1/positions')
        transport.get.assert_called_once()
        self.assertEqual(self.stats.snapshot()['windows']['10']['counts']['positions|other|rest|started'], 1)

    def test_arcus_account_get_records_status_and_never_retains_authentication(self):
        client = object.__new__(ArcusClient)
        client.api_key, client.base_url = 'SECRET_KEY', 'https://fixture.invalid'
        client.rate_limit = RateLimitGate(client.base_url, self.tmp.name)
        client.account_http = Mock()
        client.account_http.get.return_value = httpx.Response(200, json={'positions': []},
                            request=httpx.Request('GET', client.base_url+'/v1/positions'))
        client.http = Mock()
        with patch.object(stats, 'collector', return_value=self.stats):
            self.assertEqual(client._get('/v1/positions', {'address': 'SECRET_ADDRESS'}), {'positions': []})
        self.assertEqual(self.stats.snapshot()['windows']['10']['counts']['positions|other|rest|started'], 1)
        self.assertNotIn('SECRET', json.dumps(self.stats.snapshot()))

    def test_sdk_pagination_counts_each_actual_call_and_propagates_429(self):
        sdk = Mock()
        from unittest.mock import AsyncMock
        sdk.order_api.account_inactive_orders = AsyncMock(side_effect=[
            {'orders': [], 'next_cursor': 'SECRET_CURSOR'}, {'orders': []}])
        transport = OfficialSDKTransport(sdk, 0, 0)
        transport.auth = Mock(return_value='SECRET_AUTH')
        transport.rate_limit = RateLimitGate('https://fixture.invalid', self.tmp.name)
        with patch.object(stats, 'collector', return_value=self.stats):
            asyncio.run(transport.inactive_orders(1))
        counts = self.stats.snapshot()['windows']['10']['counts']
        self.assertEqual(counts['order_history|other|sdk_call|started'], 2)
        self.assertNotIn('SECRET', json.dumps(self.stats.snapshot()))


if __name__ == '__main__':
    unittest.main()
