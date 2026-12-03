"""Portable state times preserve instants on a different host timezone."""
import copy
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import unittest

from src.execution.position_transfer import portable_times, restored_times, TransferError

ROOT = Path(__file__).resolve().parents[1]


def records():
    return {'states': {'state': {'last_trade_time': '2026-07-01T10:00:00+08:00',
        'positions': [{'open_time': '2026-07-01T10:00:00+08:00',
                       'closed_time': '2026-07-01T11:00:00+08:00', 'close_started_time': None}]}},
        'events': [{'timestamp': '2026-07-01T10:00:01+08:00'}], 'journal': [], 'platform_history': None}


class TransferTimezoneTests(unittest.TestCase):
    def test_portable_and_local_conversion_preserve_instants_and_original_payload(self):
        source = records()
        original = copy.deepcopy(source)
        portable = portable_times(source)
        self.assertEqual(portable['states']['state']['positions'][0]['open_time'], '2026-07-01T02:00:00+00:00')
        self.assertEqual(portable_times(portable), portable)
        restored = restored_times(portable)
        expected = datetime.fromisoformat('2026-07-01T02:00:00+00:00').astimezone().replace(tzinfo=None).isoformat()
        self.assertEqual(restored['states']['state']['positions'][0]['open_time'], expected)
        self.assertEqual(restored_times(portable), restored)
        self.assertEqual(restored_times(restored), restored)
        self.assertEqual(source, original)
        self.assertEqual(portable['time_basis'], 'utc')

    def test_utc_payload_cannot_silently_contain_naive_state_or_event_timestamps(self):
        for field in ('open_time', 'closed_time'):
            portable = portable_times(records())
            portable['states']['state']['positions'][0][field] = '2026-07-01T10:00:00'
            with self.assertRaises(TransferError):
                restored_times(portable)
        portable = portable_times(records())
        portable['events'][0]['timestamp'] = '2026-07-01T10:00:00'
        with self.assertRaises(TransferError):
            restored_times(portable)

    def test_legacy_backup_keeps_local_time_without_guessing_source_timezone(self):
        source = records()
        source['states']['state']['positions'][0]['open_time'] = '2026-07-01T10:00:00'
        self.assertEqual(restored_times(source), source)

    @unittest.skipUnless(hasattr(time, 'tzset'), 'Host does not support process-local timezone override')
    def test_cross_timezone_and_historical_dst_in_isolated_processes(self):
        program = '''import json,sys,time
time.tzset()
from src.execution.position_transfer import portable_times,restored_times
data=json.load(sys.stdin)
print(json.dumps(portable_times(data) if sys.argv[1]=='export' else restored_times(data)))
'''
        def run(zone, action, data):
            env = dict(os.environ, TZ=zone)
            output = subprocess.run([sys.executable, '-B', '-c', program, action], cwd=ROOT,
                input=json.dumps(data), capture_output=True, text=True, timeout=10, env=env, check=True)
            return json.loads(output.stdout)
        source = records()
        state = source['states']['state']
        state['last_trade_time'] = '2026-07-01T10:00:00'
        state['positions'] = [{'open_time': '2026-07-01T10:00:00',
                              'closed_time': '2026-12-01T10:00:00'}]
        portable = run('America/New_York', 'export', source)
        row = portable['states']['state']['positions'][0]
        self.assertEqual(row['open_time'], '2026-07-01T14:00:00+00:00')
        self.assertEqual(row['closed_time'], '2026-12-01T15:00:00+00:00')
        restored = run('Asia/Shanghai', 'import', portable)
        row = restored['states']['state']['positions'][0]
        self.assertEqual(row['open_time'], '2026-07-01T22:00:00')
        self.assertEqual(row['closed_time'], '2026-12-01T23:00:00')


if __name__ == '__main__':
    unittest.main()
