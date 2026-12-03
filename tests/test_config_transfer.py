"""Offline migration coverage with generated dummy credentials only."""
import base64
import copy
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from contextlib import closing
from unittest.mock import patch

from dotenv import dotenv_values
import yaml
from src.web import config_transfer as transfer
from src.web import app as web
import test_web


PASSWORD = 'test-backup-password-2026'


def fixture(root):
    (root / 'config').mkdir(exist_ok=True)
    (root / 'config/config.yaml').write_text(yaml.safe_dump({'strategy': {'mode': 'live',
        'state_path': '/old-computer/private-state.json', 'trading': {'position_size': 42, 'max_positions': 3}},
        'common': {'network': {'proxy_url': 'http://127.0.0.1:7890'}}}), encoding='utf-8')
    (root / '.env').write_text("LIGHTER_ACCOUNT_INDEX='123'\nLIGHTER_API_KEY_INDEX='5'\n"
        "LIGHTER_API_PRIVATE_KEY='dummy-api-key-for-offline-migration'\n"
        "HTTPS_PROXY='http://user:example@127.0.0.1:7890'\n"
        "PYTHONPATH='/old-machine-only'\nUNRELATED_SECRET='not-for-export'\n", encoding='utf-8')
    (root / 'config/variational-execution.local.json').write_text(json.dumps({
        'live_enabled': True, 'account_verified': True, 'lighter_fee_verified': True,
        'lighter_fee_key_digest': 'old-proof', 'lighter_fee_checked_at': 'old-time',
        'account_id': 'old-browser-account', 'browser_debugger_address': '127.0.0.1:9222',
        'response_schema': {'executable_quote_verified': True}, 'max_notional': 42}), encoding='utf-8')
    return transfer.collect(root, {'arbdesk.crossVenuePrefs': {'selectedVenues': ['lighter', 'arcus'],
        'selectedSymbols': ['SUI'], 'unexpectedSecret': 'never-copy'},
        'desk.detailChart.lines.v1': {'upper': True, 'lower': False}})


class ConfigTransferTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.payload = fixture(self.root)

    def tearDown(self):
        self.temp.cleanup()

    def test_round_trip_is_encrypted_and_resets_machine_proofs(self):
        raw = transfer.seal(self.payload, PASSWORD)
        other = transfer.seal(self.payload, PASSWORD)
        self.assertNotEqual(raw, other)
        self.assertNotIn(b'dummy-api-key', raw)
        payload, fingerprint = transfer.open_backup(base64.b64encode(raw).decode(), PASSWORD)
        self.assertEqual(len(fingerprint), 64)
        self.assertEqual(payload, self.payload)
        self.assertNotIn('PYTHONPATH', payload['files']['.env'])
        self.assertNotIn('UNRELATED_SECRET', payload['files']['.env'])
        self.assertNotIn('unexpectedSecret', payload['preferences']['arbdesk.crossVenuePrefs'])
        profile = payload['files'][transfer.CONFIG_FILES[2]]
        self.assertFalse(profile['live_enabled'])
        self.assertFalse(profile['account_verified'])
        self.assertFalse(profile['response_schema']['executable_quote_verified'])
        self.assertNotIn('lighter_fee_key_digest', profile)
        self.assertIsNone(profile['account_id'])
        self.assertIsNone(profile['browser_debugger_address'])
        self.assertEqual(payload['files']['config/config.yaml']['strategy']['state_path'], 'data/hedge_state.json')

    def test_wrong_password_and_tampering_do_not_decrypt(self):
        raw = transfer.seal(self.payload, PASSWORD)
        for content, password in ((raw, 'a-different-password'), (raw[:-1] + bytes([raw[-1] ^ 1]), PASSWORD),
                (raw[:len(transfer.MAGIC)] + bytes([raw[len(transfer.MAGIC)] ^ 1]) + raw[len(transfer.MAGIC)+1:], PASSWORD)):
            with self.subTest(password=password), self.assertRaises(transfer.TransferError):
                transfer.open_backup(base64.b64encode(content).decode(), password)

    def test_fixed_schema_rejects_extra_files_environment_and_unsafe_shapes(self):
        for mutate in (lambda p: p['files'].update({'../../escape': {}}),
                       lambda p: p['files']['.env'].update({'PYTHONPATH': 'remote-code'}),
                       lambda p: p.update(schema=True),
                       lambda p: p.update(preferences={'other-app-session': {'token': 'x'}}),
                       lambda p: p['files']['.env'].update({'HTTP_PROXY': 'x\nINJECTED=value'}),
                       lambda p: p['files']['config/config.yaml']['strategy'].update(leverage=float('nan'))):
            bad = copy.deepcopy(self.payload)
            mutate(bad)
            with self.assertRaises(transfer.TransferError):
                transfer.seal(bad, PASSWORD)

    def test_import_rejects_invalid_strategy_before_replacing_any_files(self):
        invalid = (
            ('trading', {'max_positions': -1}),
            ('trading', {'position_size': 'private-invalid-value'}),
            ('trading', {'max_positions': 1.5}),
            ('entry_policy', {'mode': 'private-invalid-mode'}),
            ('entry_policy', {'calculation_version': 2}),
            ('channel_policy', {'lower_bps': 20, 'upper_bps': -20}),
            ('channel_policy', {'window_seconds': 900.5}),
            ('close_policy', {'mode': 'private-invalid-mode'}),
            ('wash_trading', {'trade_interval_min': -1}),
            ('wash_trading', {'trade_interval_min': 20, 'trade_interval_max': 10}),
            ('risk', []),
        )
        original = (self.root / 'config/config.yaml').read_bytes()
        for group, values in invalid:
            with self.subTest(group=group, values=values):
                bad = copy.deepcopy(self.payload)
                bad['files']['config/config.yaml']['strategy'][group] = values
                # Model a backup produced by a version which lacked validation.
                with patch.object(transfer, '_normalized', side_effect=lambda payload: payload):
                    sealed = transfer.seal(bad, PASSWORD)
                with self.assertRaises(transfer.TransferError) as failed:
                    transfer.open_backup(base64.b64encode(sealed).decode(), PASSWORD)
                self.assertNotIn('private-', str(failed.exception))
                self.assertEqual((self.root / 'config/config.yaml').read_bytes(), original)
        self.assertFalse((self.root / 'data/STOP_EXECUTION').exists())

    def test_strategy_validation_preserves_legacy_fields_without_file_or_environment_reads(self):
        from src.common.config_loader import ConfigLoader
        config = copy.deepcopy(self.payload['files']['config/config.yaml'])
        config['strategy']['wash_trading'] = {'trade_interval_min': 0, 'trade_interval_max': 300}
        config['strategy']['legacy_custom_field'] = {'enabled': True}
        before = copy.deepcopy(config)
        with patch.object(ConfigLoader, '_load_env', side_effect=AssertionError('no environment reads')):
            checked = ConfigLoader.validate_strategy(config)
        self.assertEqual(config, before)
        self.assertEqual(checked, before)
        self.assertEqual(transfer._normalized({**self.payload,
            'files': {**self.payload['files'], 'config/config.yaml': config}})['files']['config/config.yaml'], before)

    def test_invalid_and_oversize_inputs_fail_before_password_derivation(self):
        with patch.object(transfer, '_key') as derive:
            for encoded in ('not-a-backup', base64.b64encode(b'{}').decode(),
                            'x' * (transfer.MAX_BACKUP_BYTES * 2)):
                with self.assertRaises(transfer.TransferError):
                    transfer.open_backup(encoded, PASSWORD)
            derive.assert_not_called()
        for password in ('short', '', None, 'x'*257):
            with self.assertRaises(transfer.TransferError):
                transfer.seal(self.payload, password)

    def test_restore_permissions_keeps_unrelated_local_env_and_preserves_literals(self):
        self.payload['files']['.env']['HTTPS_PROXY'] = "http://user:p'ass\\word${HOME}@127.0.0.1:7890"
        transfer.restore(self.root, self.payload)
        restored = dotenv_values(self.root / '.env', interpolate=False)
        self.assertEqual(restored['HTTPS_PROXY'], self.payload['files']['.env']['HTTPS_PROXY'])
        self.assertEqual(restored['PYTHONPATH'], '/old-machine-only')
        self.assertTrue((self.root / 'data/STOP_EXECUTION').exists())
        self.assertEqual(json.loads((self.root / 'data/platform-verification.json').read_text()), {})
        self.assertEqual(yaml.safe_load((self.root / 'config/config.yaml').read_text())['strategy']['mode'], 'monitor')
        if os.name != 'nt':
            self.assertEqual((self.root / '.env').stat().st_mode & 0o777, 0o600)
        self.assertEqual(list(self.root.rglob('.config-transfer-*')), [])

    def test_write_failure_rolls_back_changed_files_and_retains_stop(self):
        before = {name: (self.root/name).read_bytes() for name in transfer.CONFIG_FILES}
        writer = transfer._write_private
        failed = False
        def fail_once(path, content):
            nonlocal failed
            if path.name == 'config.yaml' and not failed:
                failed = True
                raise OSError('simulated disk failure containing no real secret')
            return writer(path, content)
        with patch.object(transfer, '_write_private', side_effect=fail_once), self.assertRaises(transfer.TransferError):
            transfer.restore(self.root, self.payload)
        self.assertEqual(before, {name: (self.root/name).read_bytes() for name in transfer.CONFIG_FILES})
        self.assertTrue((self.root / 'data/STOP_EXECUTION').exists())

    @unittest.skipIf(os.name == 'nt', 'Symlink creation requires extra privileges on Windows')
    def test_symlink_file_and_parent_are_rejected(self):
        (self.root / '.env').unlink()
        (self.root / '.env').symlink_to(self.root / 'config/config.yaml')
        with self.assertRaises(transfer.TransferError):
            transfer.collect(self.root, {})
        with self.assertRaises(transfer.TransferError):
            transfer.restore(self.root, self.payload)
        (self.root / '.env').unlink()
        (self.root / 'config/config.yaml').unlink()
        (self.root / 'config/variational-execution.local.json').unlink()
        (self.root / 'config').rmdir()
        (self.root / 'other-config').mkdir()
        (self.root / 'config').symlink_to(self.root / 'other-config', target_is_directory=True)
        with self.assertRaises(transfer.TransferError):
            transfer.restore(self.root, self.payload)

    def test_pending_positions_unknown_orders_and_corrupt_state_block_import(self):
        data = self.root / 'data'; data.mkdir()
        state = data / 'hedge_state_lighter_arcus.json'
        for content, expected in (({'positions': [{'status': 'paired'}]}, True),
                                  ({'positions': [{'status': 'closed'}]}, False),
                                  ({'positions': [{'status': 'closed', 'accounting_pending': True}]}, False),
                                  ({'positions': [{'status': 'closed', 'pending_funding_venues': ['arcus']}]}, False)):
            state.write_text(json.dumps(content))
            self.assertEqual(transfer.pending_state(self.root), expected)
        state.write_text('corrupt')
        self.assertTrue(transfer.pending_state(self.root))
        state.unlink()
        with closing(sqlite3.connect(data/'execution_orders.sqlite')) as db, db:
            db.execute('CREATE TABLE orders(state TEXT)')
            db.execute("INSERT INTO orders VALUES('unknown')")
        opened, connect = [], sqlite3.connect
        def capture(*args, **kwargs):
            connection = connect(*args, **kwargs)
            opened.append(connection)
            return connection
        with patch('src.web.config_transfer.sqlite3.connect', side_effect=capture):
            self.assertTrue(transfer.pending_state(self.root))
        self.assertEqual(len(opened), 1)
        with self.assertRaises(sqlite3.ProgrammingError):
            opened[0].execute('SELECT 1')

    def test_recursive_yaml_is_bounded_and_state_records_never_export(self):
        (self.root/'data').mkdir()
        (self.root/'data/hedge_state.json').write_text('private-trading-state')
        self.assertNotIn('private-trading-state', json.dumps(transfer.collect(self.root, {})))
        (self.root/'config/config.yaml').write_text('strategy: &cycle {recursive: *cycle}')
        with self.assertRaises(transfer.TransferError):
            transfer.collect(self.root, {})


class ConfigTransferRouteTests(unittest.TestCase):
    def setUp(self):
        test_web.WebTests.setUp(self)
        self.root = Path(self.temp.name)
        self.bundle = fixture(self.root)
        for name, value in {'ROOT': self.root, 'migration_restart_required': False,
                'credentials_verified': False, 'lighter_verification': {}, 'platform_verification': {}}.items():
            p = patch.object(web, name, value); p.start(); self.patches.append(p)
        self.headers = {'X-Local-Token': web.credentials_token}
        raw = transfer.seal(self.bundle, PASSWORD)
        self.input = {'backup': base64.b64encode(raw).decode(), 'password': PASSWORD}

    tearDown = test_web.WebTests.tearDown

    def preview(self):
        response = self.client.post('/api/config-transfer/preview', json=self.input, headers=self.headers)
        self.assertEqual(response.status_code, 200, response.get_json())
        return response.get_json()['backup_id']

    def test_export_is_attachment_not_plaintext_and_preview_never_writes(self):
        before = (self.root/'.env').read_bytes()
        result = self.client.post('/api/config-transfer/export', json={'password': PASSWORD,
            'password_confirm': PASSWORD, 'preferences': {}}, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        self.assertIn('attachment', result.headers['Content-Disposition'])
        self.assertEqual(result.headers['Cache-Control'], 'no-store')
        self.assertNotIn(b'dummy-api-key', result.data)
        self.preview()
        self.assertEqual((self.root/'.env').read_bytes(), before)
        self.assertFalse((self.root/'data/STOP_EXECUTION').exists())

    def test_csrf_remote_origin_and_size_are_rejected(self):
        for options in ({}, {'headers': {'X-Local-Token': 'wrong'}},
                {'headers': {**self.headers, 'Origin': 'https://evil.example'}},
                {'headers': self.headers, 'environ_overrides': {'REMOTE_ADDR': '10.0.0.1'}}):
            response = self.client.post('/api/config-transfer/export', json={'password': PASSWORD}, **options)
            self.assertEqual(response.status_code, 403)
        response = self.client.post('/api/config-transfer/preview', data='x'*(transfer.MAX_REQUEST_BYTES+1),
            content_type='application/json', headers=self.headers)
        self.assertEqual(response.status_code, 413)

    def test_import_requires_matching_preview_and_stops_future_writes_until_restart(self):
        response = self.client.post('/api/config-transfer/import', json=self.input, headers=self.headers)
        self.assertEqual(response.status_code, 400)
        fingerprint = self.preview()
        response = self.client.post('/api/config-transfer/import', json={**self.input,'backup_id': fingerprint}, headers=self.headers)
        self.assertEqual(response.status_code, 200, response.get_json())
        self.assertFalse(response.get_json()['live_enabled'])
        self.assertTrue(web.migration_restart_required)
        self.assertTrue((self.root/'data/STOP_EXECUTION').exists())
        response = self.client.post('/api/execution/once', json={}, headers=self.headers)
        self.assertEqual(response.status_code, 409)
        self.assertIn('重启', response.get_json()['error'])
        with patch.object(web.local_credentials, 'verify') as verify:
            web.refresh_saved_verifications()
            verify.assert_not_called()

    def test_running_or_pending_state_cannot_be_overwritten(self):
        fingerprint = self.preview()
        web.trading_status['running'] = True
        before = (self.root/'.env').read_bytes()
        response = self.client.post('/api/config-transfer/import', json={**self.input,'backup_id': fingerprint}, headers=self.headers)
        self.assertEqual(response.status_code, 409)
        self.assertEqual((self.root/'.env').read_bytes(), before)
        self.assertFalse(web.migration_restart_required)
        web.trading_status['running'] = False
        (self.root/'data/hedge_state_test.json').write_text('{"positions":[{"status":"paired"}]}')
        response = self.client.post('/api/config-transfer/import', json={**self.input,'backup_id': fingerprint}, headers=self.headers)
        self.assertEqual(response.status_code, 409)

    def test_errors_hide_password_key_and_internal_exception_text(self):
        with patch.object(transfer, 'collect', side_effect=OSError('dummy-api-key secret-internal-path')):
            result = self.client.post('/api/config-transfer/export', json={'password': PASSWORD,
                'password_confirm': PASSWORD}, headers=self.headers)
        self.assertEqual(result.status_code, 503)
        self.assertNotIn('dummy-api-key', result.get_data(as_text=True))
        self.assertNotIn(PASSWORD, result.get_data(as_text=True))

    def test_position_export_requires_stopped_runtime_but_config_only_does_not(self):
        web.trading_status['running'] = True
        body = {'password': PASSWORD, 'password_confirm': PASSWORD, 'include_positions': True}
        with patch.object(transfer, 'collect') as collect:
            result = self.client.post('/api/config-transfer/export', json=body, headers=self.headers)
            self.assertEqual(result.status_code, 409)
            collect.assert_not_called()
        result = self.client.post('/api/config-transfer/export', json={**body, 'include_positions': False}, headers=self.headers)
        self.assertEqual(result.status_code, 200)
        self.assertFalse((self.root/'data/STOP_EXECUTION').exists(), 'export never changes source trading state')

    def test_position_preview_import_and_status_do_not_query_before_restart(self):
        from dataclasses import asdict
        from datetime import datetime
        from src.strategy.arbitrage_strategy import Position
        bundle = copy.deepcopy(self.bundle)
        row = asdict(Position('SUI', 'short', 'buy', 5, 5, 1.1, 1.0, datetime.now(),
            id='portable-hedge', status='open', variational_venue='lighter', lighter_venue='arcus'))
        row['open_time'] = row['open_time'].isoformat()
        closed = copy.deepcopy(row); closed.update(id='closed-history', status='closed', accounting_pending=True)
        bundle['files']['.env'].update(ARCUS_WALLET_ADDRESS='test-wallet', ARCUS_ACCOUNT_INDEX='0')
        bundle.update(schema=2, trading={'states': {'data/hedge_state_lighter_arcus.json': {'positions': [row, closed]}},
                                        'journal': [], 'events': [], 'platform_history': None})
        self.input['backup'] = base64.b64encode(transfer.seal(bundle, PASSWORD)).decode()
        preview = self.client.post('/api/config-transfer/preview', json=self.input, headers=self.headers).get_json()
        self.assertEqual(preview['summary']['open_positions'], 1)
        self.assertEqual(preview['summary']['closed_positions'], 1)
        with patch.object(web.execution_console, '_auto_reconcile_loop') as reconcile:
            result = self.client.post('/api/config-transfer/import', json={**self.input, 'backup_id': preview['backup_id']},
                                      headers=self.headers)
            self.assertEqual(result.status_code, 200, result.get_json())
            self.assertTrue(web.execution_console.migration_pending_restart)
            self.assertEqual(web.execution_console.status()['venues'], ['lighter', 'arcus'])
            reconcile.assert_not_called()
        saved = json.loads((self.root/'data/hedge_state_lighter_arcus.json').read_text())
        self.assertEqual(len(saved['positions']), 2)
        self.assertFalse(saved['resume_verified'])
        self.assertNotIn('resume_proof', saved)
