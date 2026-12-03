"""Offline portability regressions; also executed by the Windows package job."""
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.common.platform_support import execution_python, process_alive, open_private_read
from src.execution.journal import execution_lease


class PlatformSupportTests(unittest.TestCase):
    def test_windows_stop_without_identity_never_claims_an_occupied_service_stopped(self):
        from scripts import windows_launcher as launcher
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch.object(launcher, 'occupied_service_ports', return_value=[5001, 5002]), \
                    patch('sys.stdout', new_callable=io.StringIO) as output:
                self.assertEqual(launcher.stop(root), 1)
            self.assertTrue((root / 'data/STOP_EXECUTION').exists())
            self.assertIn('5001', output.getvalue())
            self.assertIn('5002', output.getvalue())
            with patch.object(launcher, 'occupied_service_ports', return_value=[]), \
                    patch('sys.stdout', new_callable=io.StringIO):
                self.assertEqual(launcher.stop(root), 0)

    def test_windows_stop_handles_corrupt_or_partial_startup_record(self):
        from scripts import windows_launcher as launcher
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '.run').mkdir()
            path = root / '.run/windows-services.json'
            for content in ('{', '[]', 'null', '[1]', '{"services":null}',
                            '{"run_id":"old","services":[],"supervisor":null}'):
                path.write_text(content, encoding='utf-8')
                with patch.object(launcher, 'occupied_service_ports', return_value=[5001]), \
                        patch('sys.stdout', new_callable=io.StringIO):
                    self.assertEqual(launcher.stop(root), 1)
                self.assertTrue((root / 'data/STOP_EXECUTION').exists())

    def test_windows_stop_verifies_ports_even_when_recorded_services_are_gone(self):
        from scripts import windows_launcher as launcher
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / '.run').mkdir()
            state = {'run_id': 'old', 'services': [], 'supervisor': {}}
            (root / '.run/windows-services.json').write_text(json.dumps(state), encoding='utf-8')
            with patch.object(launcher, 'owned_process', return_value=None), \
                    patch.object(launcher, 'terminate_services', return_value=True), \
                    patch.object(launcher, 'occupied_service_ports', return_value=[5002]), \
                    patch('sys.stdout', new_callable=io.StringIO):
                self.assertEqual(launcher.stop(root), 1)

    def test_port_check_detects_listener_and_release_without_connecting(self):
        from scripts.windows_launcher import occupied_service_ports
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
            listener.listen(1)
            self.assertEqual(occupied_service_ports([port]), [port])
        self.assertEqual(occupied_service_ports([port]), [])

    def test_worker_liveness_query_never_terminates_child(self):
        child = subprocess.Popen([sys.executable, '-c', 'import sys; sys.stdin.read()'], stdin=subprocess.PIPE)
        try:
            self.assertTrue(process_alive(child.pid))
            self.assertIsNone(child.poll())
        finally:
            child.communicate(timeout=5)
        self.assertFalse(process_alive(child.pid))

    def test_lease_excludes_another_process_then_releases(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / '锁.lock'
            program = ('import sys; from src.execution.journal import execution_lease; '
                       '\ntry:\n with execution_lease(sys.argv[1]): pass'
                       '\nexcept RuntimeError: sys.exit(7)')
            command = [sys.executable, '-c', program, str(path)]
            with execution_lease(path):
                self.assertEqual(subprocess.run(command, cwd=ROOT, timeout=5).returncode, 7)
            self.assertEqual(subprocess.run(command, cwd=ROOT, timeout=5).returncode, 0)

    def test_execution_python_keeps_posix_path_and_supports_portable_windows(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with patch('src.common.platform_support.sys.platform', 'win32'):
                self.assertEqual(execution_python(root), root / '.venv-execution/Scripts/python.exe')
                (root / 'python').mkdir()
                (root / 'python/python.exe').touch()
                self.assertEqual(execution_python(root), root / 'python/python.exe')
            with patch('src.common.platform_support.sys.platform', 'darwin'):
                self.assertEqual(execution_python(root), root / '.venv-execution/bin/python')

    def test_private_read_preserves_content(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'token'
            path.write_text('private', encoding='utf-8')
            with os.fdopen(open_private_read(path)) as stream:
                self.assertEqual(stream.read(), 'private')

    def test_source_package_never_copies_local_data(self):
        from scripts.build_windows import stage
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('src', 'scripts', 'browser_extension', 'config', 'data', 'logs'):
                (root / name).mkdir()
            for name in ('VERSION', 'main.py', 'start-windows.cmd', 'stop-windows.cmd', 'README.md',
                         'requirements-windows.txt', 'requirements-runtime.txt', 'requirements-execution.txt'):
                (root / name).write_text('example', encoding='utf-8')
            for name in ('config.example.yaml', 'variational-execution.example.json'):
                (root / 'config' / name).write_text('example', encoding='utf-8')
            (root / 'docs').mkdir()
            (root / 'docs/windows-package.md').write_text('example', encoding='utf-8')
            (root / 'docs/customer-acceptance.md').write_text('example', encoding='utf-8')
            for name in ('.env', 'config/config.yaml', 'config/variational-execution.local.json',
                         'data/positions.sqlite', 'logs/secret.log', 'src/user-export.arbbackup'):
                (root / name).write_text('DO_NOT_SHIP', encoding='utf-8')
            package = root / 'output'
            stage(root, package)
            self.assertFalse((package / '.env').exists())
            self.assertFalse((package / 'data').exists())
            self.assertFalse((package / 'config/config.yaml').exists())
            self.assertFalse((package / 'src/user-export.arbbackup').exists())
            self.assertTrue((package / 'config/config.example.yaml').is_file())

    @unittest.skipUnless(importlib.util.find_spec('psutil'), 'psutil installed by Windows CI')
    def test_stop_rejects_reused_pid_and_terminates_verified_service_tree(self):
        import psutil
        from scripts.windows_launcher import owned_process, terminate_services
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            script = root / 'src/web/app.py'
            script.parent.mkdir(parents=True)
            (root / 'data').mkdir()
            script.write_text('import sys; sys.stdin.read()', encoding='utf-8')
            child = subprocess.Popen([sys.executable, str(script)], cwd=root, stdin=subprocess.PIPE)
            try:
                record = {'role': 'web', 'pid': child.pid, 'created_at': psutil.Process(child.pid).create_time()}
                self.assertIsNone(owned_process({**record, 'created_at': record['created_at'] - 100}, root))
                self.assertIsNotNone(owned_process(record, root))
                self.assertTrue(terminate_services(root, {'services': [record]}))
                child.wait(timeout=5)
                self.assertTrue((root / 'data/STOP_EXECUTION').exists())
            finally:
                if child.poll() is None:
                    child.kill()
                child.communicate(timeout=5)


if __name__ == '__main__':
    unittest.main()
