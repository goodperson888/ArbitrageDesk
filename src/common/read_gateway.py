"""Respect an explicit gateway CAPTCHA; never retry through another route."""
import math
import json
import logging
import os
from pathlib import Path
import tempfile
import threading
import time

from src.common import file_lock


log = logging.getLogger(__name__)


class GatewayChallengeError(RuntimeError):
    status = 405

    def __init__(self, seconds=30):
        self.retry_after_seconds = max(1, math.ceil(seconds))
        super().__init__('平台网关要求验证码验证，暂停只读请求，等待平台恢复或完成验证')


class ReadGateway:
    def __init__(self, origin_path=None):
        self.lock = threading.Lock()
        self.until = 0.
        self.path = Path(origin_path).with_suffix('.gateway.json') if origin_path is not None else None

    def _shared_state(self):
        if self.path is None:
            return {}
        try:
            if self.path.stat().st_size > 2048:
                return {}
            data = json.loads(self.path.read_text())
            until = float(data['until'])
            last = float(data['last'])
            # This is a short cooldown, never a permanent startup lock.
            if (not math.isfinite(until) or not math.isfinite(last)
                    or not 0 <= time.time()-last <= 60 or not 0 <= until-last <= 30):
                return {}
            return data
        except (OSError, ValueError, TypeError, KeyError):
            return {}

    def _share_rejection(self, request_path):
        if self.path is None:
            return
        from src.common.request_stats import endpoint
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            # Reject locally even if another process is writing the shared
            # state. Never let diagnostics/file contention hide the CAPTCHA.
            with self.path.with_suffix('.lock').open('a') as lock:
                file_lock.flock(lock, file_lock.LOCK_EX | file_lock.LOCK_NB)
                now = time.time()
                previous = self._shared_state()
                active = float(previous.get('until', 0)) > now
                payload = {'until': now+30, 'last': now, 'status': 405,
                           'trigger_endpoint': previous.get('trigger_endpoint', 'other')
                               if active else endpoint(request_path),
                           'pid': previous.get('pid', os.getpid()) if active else os.getpid()}
                fd, temporary = tempfile.mkstemp(dir=self.path.parent, prefix='.gateway-')
                try:
                    with os.fdopen(fd, 'w') as out:
                        json.dump(payload, out)
                    os.replace(temporary, self.path)
                finally:
                    if os.path.exists(temporary):
                        os.unlink(temporary)
        except (OSError, ValueError, TypeError):
            log.warning('Gateway shared cooldown could not persist; local cooldown remains active')

    def check(self):
        with self.lock:
            remaining = self.until-time.monotonic()
            remaining = max(remaining, float(self._shared_state().get('until', 0))-time.time())
        if remaining > 0:
            raise GatewayChallengeError(remaining)

    def reject(self, status, headers, request_path=None):
        if status != 405:
            return
        action = next((str(v).lower() for k, v in (headers or {}).items()
                       if str(k).lower() == 'x-amzn-waf-action'), '')
        if status == 405 and action in ('captcha', 'challenge'):
            with self.lock:
                self.until = time.monotonic()+30
                self._share_rejection(request_path)
            raise GatewayChallengeError()
