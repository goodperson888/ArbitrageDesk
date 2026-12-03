"""Explicit CAPTCHA rejection is respected without changing transport routes."""
import unittest
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from unittest.mock import Mock, patch
import httpx

from src.common.market_data import PublicClient
from src.common.read_gateway import ReadGateway, GatewayChallengeError
from src.execution.telemetry import safe_reason
from src.lighter.execution import SDKLoop


class ReadGatewayTests(unittest.TestCase):
    def test_rejection_is_shared_across_processes_and_restart_with_host_isolation(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'origin.json'
            first, peer = ReadGateway(path), ReadGateway(path)
            with self.assertRaises(GatewayChallengeError):
                first.reject(405, {'x-amzn-waf-action': 'captcha'}, '/api/v1/account?secret=private')
            with self.assertRaises(GatewayChallengeError):
                peer.check()
            child = subprocess.run([sys.executable, '-B', '-c',
                'import sys; from src.common.read_gateway import ReadGateway, GatewayChallengeError\n'
                'try: ReadGateway(sys.argv[1]).check()\n'
                'except GatewayChallengeError: print("gated")\n', str(path)],
                capture_output=True, text=True, timeout=5)
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertEqual(child.stdout.strip(), 'gated')
            ReadGateway(Path(tmp)/'other-host.json').check()
            saved = json.loads(first.path.read_text())
            self.assertEqual(saved['trigger_endpoint'], 'account')
            self.assertNotIn('secret', first.path.read_text())
            with patch('src.common.read_gateway.time.time', return_value=saved['until']+.1):
                peer.check()

    def test_two_clients_and_sdk_obey_shared_gate_without_more_http_or_signed_block(self):
        with tempfile.TemporaryDirectory() as tmp:
            calls = []
            def reply(request):
                calls.append(request.url.path)
                return httpx.Response(405, headers={'x-amzn-waf-action': 'captcha'})
            with httpx.Client(transport=httpx.MockTransport(reply)) as session:
                a = PublicClient('https://fixture.invalid', session=session)
                b = PublicClient('https://fixture.invalid', session=session)
                a.read_gateway = ReadGateway(Path(tmp)/'same-host.json')
                b.read_gateway = ReadGateway(Path(tmp)/'same-host.json')
                a.rate_limit = b.rate_limit = Mock()
                with self.assertRaises(GatewayChallengeError):
                    a.get('/account', ttl=0)
                with self.assertRaises(GatewayChallengeError):
                    b.get('/markets', ttl=0)
                class Transport:
                    rate_limit = None
                    async def position_funding(self):
                        raise AssertionError('must not send a read')
                    async def submit(self):
                        return 'signed'
                    async def close(self):
                        pass
                bridge = SDKLoop(Transport, read_gateway=b.read_gateway)
                try:
                    with self.assertRaises(GatewayChallengeError):
                        bridge.call('position_funding')
                    self.assertEqual(bridge.call('submit'), 'signed')
                finally:
                    bridge.close()
                self.assertEqual(calls, ['/account'])

    def test_persistence_failure_keeps_original_challenge_and_local_pause(self):
        gate = ReadGateway(Path('/unused-test-origin.json'))
        with patch.object(Path, 'mkdir', side_effect=PermissionError), \
                self.assertLogs('src.common.read_gateway', level='WARNING'):
            with self.assertRaises(GatewayChallengeError):
                gate.reject(405, {'x-amzn-waf-action': 'captcha'})
        with self.assertRaises(GatewayChallengeError):
            gate.check()

    def test_invalid_or_old_shared_file_does_not_lock_startup(self):
        with tempfile.TemporaryDirectory() as tmp:
            gate = ReadGateway(Path(tmp)/'origin.json')
            for value in ('[]', '{"until": "NaN", "last": 1}', '{"until": 9999999999, "last": 1}', '{'):
                gate.path.write_text(value)
                gate.check()

    def test_explicit_challenge_is_shared_across_paths_and_expires(self):
        calls = []
        def reply(request):
            calls.append(request.url.path)
            return httpx.Response(405, headers={'X-Amzn-Waf-Action': 'captcha'}, text='private body')
        with httpx.Client(transport=httpx.MockTransport(reply)) as session:
            client = PublicClient('https://fixture.invalid', session=session, proxy_url='http://proxy.invalid:80')
            client.read_gateway = ReadGateway()
            client.rate_limit = Mock()
            with patch('src.common.read_gateway.time.monotonic', return_value=10):
                with self.assertRaises(GatewayChallengeError) as error:
                    client.get('/account', ttl=0)
                self.assertNotIn('private', safe_reason(error.exception))
                with self.assertRaises(GatewayChallengeError):
                    client.get('/markets', ttl=0)
            self.assertEqual(calls, ['/account'])
            self.assertIsNone(client._direct_session)
            with patch('src.common.read_gateway.time.monotonic', return_value=40):
                with self.assertRaises(GatewayChallengeError):
                    client.get('/markets', ttl=0)
            self.assertEqual(len(calls), 2)

    def test_ordinary_http_errors_never_become_captcha(self):
        gate = ReadGateway()
        for status in (401, 403, 405, 429, 503):
            gate.reject(status, {})
            gate.check()
        with self.assertRaises(GatewayChallengeError):
            gate.reject(405, {'x-amzn-waf-action': 'challenge'})
        ReadGateway().check()

    def test_sdk_respects_public_gate_but_signed_requests_are_not_discarded(self):
        gate = ReadGateway()
        class Transport:
            rate_limit = None
            async def position_funding(self):
                raise RuntimeError('should be gated before request')
            async def submit(self):
                return 'signed-result'
            async def close(self):
                pass
        bridge = SDKLoop(Transport, read_gateway=gate)
        try:
            with self.assertRaises(GatewayChallengeError):
                gate.reject(405, {'x-amzn-waf-action': 'captcha'})
            with self.assertRaises(GatewayChallengeError):
                bridge.call('position_funding')
            self.assertEqual(bridge.call('submit'), 'signed-result')
        finally:
            bridge.close()

    def test_sdk_rejection_sets_same_gate_and_does_not_expose_body(self):
        gate = ReadGateway()
        class Transport:
            rate_limit = None
            async def position_funding(self):
                error = RuntimeError('private URL and response')
                error.status, error.headers = 405, {'x-amzn-waf-action': 'captcha'}
                raise error
            async def close(self):
                pass
        bridge = SDKLoop(Transport, read_gateway=gate)
        try:
            with self.assertRaises(GatewayChallengeError) as error:
                bridge.call('position_funding')
            self.assertNotIn('private', safe_reason(error.exception))
            with self.assertRaises(GatewayChallengeError):
                gate.check()
        finally:
            bridge.close()
