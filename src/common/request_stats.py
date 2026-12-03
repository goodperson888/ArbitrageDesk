"""Bounded, credential-free request evidence; persistence is background-only."""
from collections import Counter, deque
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import sys
import threading
from time import monotonic as _monotonic, time as _wall_time

from src.common import file_lock


_registry, _registry_lock = {}, threading.Lock()
_wake, _writer_lock = threading.Event(), threading.Lock()
_writer = None
_started = _wall_time()


def endpoint(path):
    # Return fixed categories, never a URL, account, symbol, query or method argument.
    name = str(path).split('?', 1)[0].rstrip('/')
    exact = {'/v1/account': 'account', '/api/v1/account': 'account',
             '/v1/positions': 'positions', '/v1/orders': 'orders',
             '/v1/funding': 'funding', '/v1/markets': 'catalog',
             '/api/v1/orderBookDetails': 'catalog', '/api/v1/orderBooks': 'catalog',
             'active_orders': 'active_orders', 'inactive_orders': 'order_history',
             'trades': 'trades', 'position_funding': 'funding',
             'find_order': 'order_history'}
    if name in exact:
        return exact[name]
    for prefix, category in (('/v1/bbo/', 'reference'), ('/v1/l2Orderbook/', 'book'),
                             ('/v1/order/', 'order_history')):
        if name.startswith(prefix):
            return category
    return {'/api/v1/orderBookOrders': 'book'}.get(name, 'other')


def purpose(discovery):
    from src.execution.read_trace import current_read_kind
    from src.execution.preparation import is_preparing
    kind = current_read_kind()
    if kind is None and is_preparing():
        return 'entry_preparation'
    return {'account': 'position_account', 'quote': 'position_quote',
            'grid': 'exit_estimate', 'entry': 'entry_accounting'}.get(
                kind, 'discovery' if discovery else 'other')


def role():
    args = ' '.join(sys.argv[:3])
    for marker, name in (('execution.worker', 'execution'), ('execution/worker', 'execution'),
                         ('uvicorn', 'api'), ('web/app.py', 'web'), ('src.web.app', 'web')):
        if marker in args:
            return name
    return 'other'


class RequestStats:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = threading.Lock()
        self.buckets = deque(maxlen=120)
        self.events = deque(maxlen=30)
        self.incidents = deque(maxlen=4)
        self.active, self.last_seen = 0, _wall_time()
        self.dirty = False
        self._pruned = False

    def _bucket(self):
        now = int(_monotonic())
        if not self.buckets or self.buckets[-1]['second'] != now:
            self.buckets.append(dict(second=now, counts=Counter(), peak=self.active))
        return self.buckets[-1]

    def begin(self, path, discovery=False, source='rest'):
        source = source if source in ('rest', 'sdk_call') else 'other'
        key = endpoint(path)+'|'+purpose(discovery)+'|'+source
        with self.lock:
            self.active += 1
            bucket = self._bucket()
            bucket['counts'][key+'|started'] += 1
            bucket['peak'] = max(bucket['peak'], self.active)
            self.last_seen, self.dirty = _wall_time(), True
        return key

    def finish(self, key, status, error):
        if isinstance(status, int):
            result = ('http_429' if status == 429 else 'http_5xx' if status >= 500 else
                      'http_4xx' if status >= 400 else 'response')
        else:
            name = type(error).__name__ if error else ''
            result = ('pool_timeout' if name == 'PoolTimeout' else
                      'timeout' if 'Timeout' in name else 'error' if error else 'completed')
        if status == 405:
            from src.common.read_gateway import GatewayChallengeError
            action = next((str(value).lower() for name, value in
                           (getattr(error, 'headers', None) or {}).items()
                           if str(name).lower() == 'x-amzn-waf-action'), '')
            if isinstance(error, GatewayChallengeError) or action in ('captcha', 'challenge'):
                result = 'http_captcha'
        with self.lock:
            self._bucket()['counts'][key+'|'+result] += 1
            self.active = max(0, self.active-1)
            self.last_seen, self.dirty = _wall_time(), True
            if result == 'http_captcha':
                self.incidents.append(dict(kind='gateway_challenge', at=_wall_time(), http_status=405,
                                           trigger_endpoint=key.split('|', 1)[0], observed=self._snapshot()))
        if result == 'http_captcha':
            _wake.set()

    def event(self, name):
        if name not in ('local_cooldown', 'public_ws_connect_attempt', 'public_ws_connect', 'public_ws_disconnect',
                        'private_ws_connect_attempt', 'private_ws_connect', 'private_ws_disconnect'):
            return
        with self.lock:
            self._bucket()['counts']['event|'+name] += 1
            if name != 'local_cooldown':
                self.events.append(dict(at=_wall_time(), event=name))
            self.last_seen, self.dirty = _wall_time(), True

    def rejected(self, cooldown, server_retry, headers=None, request_path=None):
        limits = {}
        for name in ('RateLimit-Limit', 'RateLimit-Remaining', 'RateLimit-Reset',
                     'X-RateLimit-Limit', 'X-RateLimit-Remaining', 'X-RateLimit-Reset'):
            try:
                value = float((headers or {}).get(name))
                if math.isfinite(value) and 0 <= value <= 1e12:
                    limits[name] = value
            except (TypeError, ValueError):
                pass
        with self.lock:
            self.incidents.append(dict(at=_wall_time(), cooldown_seconds=round(cooldown, 3),
                                       server_retry_after_seconds=round(server_retry, 3),
                                       trigger_endpoint=endpoint(request_path), quota_headers=limits,
                                       observed=self._snapshot()))
            self.dirty = True
        _wake.set()

    def _snapshot(self):
        now = _monotonic()
        windows = {}
        for seconds in (10, 60):
            counts, peak = Counter(), 0
            for bucket in self.buckets:
                if 0 <= now-bucket['second'] < seconds:
                    counts.update(bucket['counts'])
                    peak = max(peak, bucket['peak'])
            metrics = sorted(counts.items(), key=lambda item: (
                'http_429' in item[0] or 'http_captcha' in item[0] or 'timeout' in item[0], item[1]), reverse=True)
            windows[str(seconds)] = dict(counts=dict(metrics[:96]), peak_in_flight=peak,
                omitted_metric_groups=max(0, len(metrics)-96),
                requests_started=sum(v for k, v in counts.items() if k.endswith('|started')),
                http_429=sum(v for k, v in counts.items() if k.endswith('|http_429')),
                http_captcha=sum(v for k, v in counts.items() if k.endswith('|http_captcha')))
        platform = 'other'
        for host, label in (('api.arcus.xyz', 'arcus'), ('mainnet.zklighter.elliot.ai', 'lighter'),
                            ('api.lighter.xyz', 'lighter'), ('api.rh.lighter.xyz', 'lighter_rh')):
            if hashlib.sha256(host.encode()).hexdigest()[:24] == self.path.stem:
                platform = label
                break
        return dict(schema_version=1, origin_id=self.path.stem, platform=platform, pid=os.getpid(), role=role(),
                    collector_started_at=_started, last_seen=self.last_seen,
                    sampled_at=_wall_time(),
                    active=self.active, windows=windows, events=list(self.events),
                    coverage='read_only_rest_and_sdk_pages; signed_sends_and_external_clients_not_observed')

    def snapshot(self):
        with self.lock:
            return self._snapshot()


def _atomic(path, data):
    # Only the diagnostics thread calls this. File writes never hold a trading lock.
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(path.name+'.tmp')
    try:
        with temporary.open('w') as out:
            json.dump(data, out, separators=(',', ':'))
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _load(path, limit=262144):
    if path.stat().st_size > limit:
        raise ValueError('diagnostic size limit')
    return json.loads(path.read_text())


def persist(stats):
    with stats.lock:
        data, incidents = stats._snapshot(), list(stats.incidents)
        stats.dirty = False
    own = stats.path.with_suffix('.requests.'+str(os.getpid())+'.json')
    _atomic(own, data)
    if not incidents and stats._pruned:
        return
    peers = []
    files = sorted(stats.path.parent.glob(stats.path.stem+'.requests.*.json'),
                   key=lambda p: p.stat().st_mtime, reverse=True)
    for path in files[:24]:
        try:
            peer = _load(path)
            if 0 <= _wall_time()-peer['last_seen'] <= 65:
                peer['snapshot_age_seconds'] = round(max(0, _wall_time()-peer['sampled_at']), 3)
                peers.append(peer)
        except (OSError, ValueError, KeyError, TypeError):
            pass
    for path in files[24:]:
        try:
            path.unlink()
        except OSError:
            pass
    stats._pruned = True
    if not incidents:
        return
    reports = (('.rate-incidents.json', [item for item in incidents
                                       if item.get('kind') != 'gateway_challenge']),
               ('.gateway-incidents.json', [item for item in incidents
                                          if item.get('kind') == 'gateway_challenge']))
    with stats.path.with_suffix('.diagnostic.lock').open('a') as lock:
        file_lock.flock(lock, file_lock.LOCK_EX | file_lock.LOCK_NB)
        try:
            for suffix, items in reports:
                if not items:
                    continue
                report = stats.path.with_suffix(suffix)
                try:
                    saved = _load(report, 1048576)
                except (OSError, ValueError):
                    saved = []
                saved = saved if isinstance(saved, list) else []
                for incident in items:
                    incident.update(origin_id=stats.path.stem, pid=os.getpid(),
                                    peer_snapshots=peers[:8], periodic_flush_seconds=5)
                saved = (saved+items)[-12:]
                while len(json.dumps(saved)) > 524288 and len(saved) > 1:
                    saved.pop(0)
                _atomic(report, saved)
                with stats.lock:
                    written = {id(item) for item in items}
                    stats.incidents = deque((item for item in stats.incidents if id(item) not in written), maxlen=4)
        finally:
            file_lock.flock(lock, file_lock.LOCK_UN)


def _run():
    while True:
        _wake.wait(5)
        _wake.clear()
        with _registry_lock:
            values = list(_registry.values())
        for stats in values:
            if stats.dirty:
                try:
                    persist(stats)
                except Exception:
                    # Diagnostics cannot change a request, cooldown or order result.
                    with stats.lock:
                        stats.dirty = True


def _start_writer():
    global _writer
    with _writer_lock:
        if _writer is None or not _writer.is_alive():
            _writer = threading.Thread(target=_run, name='request-diagnostics', daemon=True)
            _writer.start()


def collector(path):
    key = str(path), os.getpid()
    with _registry_lock:
        stats = _registry.get(key)
        if stats is None:
            if len(_registry) >= 32:
                return None
            stats = _registry[key] = RequestStats(path)
    _start_writer()
    return stats


def event(path, name):
    try:
        stats = collector(path) if isinstance(path, (str, Path)) else None
        if stats:
            stats.event(name)
    except Exception:
        pass


def rejected(path, cooldown, server_retry, headers=None, request_path=None):
    try:
        stats = collector(path) if isinstance(path, (str, Path)) else None
        if stats:
            stats.rejected(cooldown, server_retry, headers, request_path)
    except Exception:
        pass


@contextmanager
def request(path, endpoint_path, discovery=False, source='rest'):
    stats, token, status, error = None, None, [None], None
    try:
        stats = collector(path) if isinstance(path, (str, Path)) else None
        token = stats.begin(endpoint_path, discovery, source) if stats else None
    except Exception:
        stats = None
    try:
        yield status
    except BaseException as exc:
        error = exc
        if status[0] is None and isinstance(getattr(exc, 'status', None), int):
            status[0] = exc.status
        raise
    finally:
        if stats and token:
            try:
                stats.finish(token, status[0], error)
            except Exception:
                pass
