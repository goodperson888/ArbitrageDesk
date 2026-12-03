"""Recover a stalled account GET pool without retrying a trading operation."""
import logging
import threading
import time

import httpx


log = logging.getLogger(__name__)


class AccountReadTransport:
    def __init__(self, proxy_url=None):
        self._proxy_url = proxy_url
        self._lock = threading.Lock()
        self._client = self._new_client()
        self._active = {}
        self._retired = set()
        self._failures = 0
        self._last_rebuild = float('-inf')
        self._closed = False

    def _new_client(self):
        return httpx.Client(
            timeout=httpx.Timeout(3., connect=2., pool=.5),
            proxy=self._proxy_url, trust_env=False,
            limits=httpx.Limits(max_connections=8, max_keepalive_connections=4,
                                keepalive_expiry=5.))

    @staticmethod
    def _close_client(client):
        try:
            client.close()
        except Exception:
            # Transport exceptions may contain account URLs or proxy secrets.
            log.warning('Arcus retired account connection pool could not close')

    def _record_result(self, client, pool_timeout):
        with self._lock:
            if self._closed or client is not self._client:
                return
            self._failures = self._failures + 1 if pool_timeout else 0
            now = time.monotonic()
            if self._failures < 3 or now - self._last_rebuild < 15:
                return
            self._last_rebuild = now
            try:
                replacement = self._new_client()
            except Exception:
                log.warning('Arcus account connection pool rebuild failed')
                return  # Keep the original PoolTimeout and existing backoff.
            self._client = replacement
            self._failures = 0
            self._retired.add(client)
        log.warning('Arcus stalled account connection pool rebuilt; next read will reconnect')

    def get(self, *args, **kwargs):
        with self._lock:
            if self._closed:
                raise RuntimeError('Arcus account transport is closed')
            client = self._client
            self._active[client] = self._active.get(client, 0) + 1
        try:
            response = client.get(*args, **kwargs)
        except httpx.PoolTimeout:
            self._record_result(client, True)
            raise  # Never add an inline retry or bypass the REST rate gate.
        except Exception:
            self._record_result(client, False)
            raise
        else:
            self._record_result(client, False)
            return response
        finally:
            close = False
            with self._lock:
                remaining = self._active[client] - 1
                if remaining:
                    self._active[client] = remaining
                else:
                    del self._active[client]
                    if client in self._retired:
                        self._retired.remove(client)
                        close = True
            if close:
                self._close_client(client)

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._retired.add(self._client)
            idle = [client for client in self._retired if client not in self._active]
            self._retired.difference_update(idle)
        for client in idle:
            self._close_client(client)
