"""Coalesce stream notifications without calculating inside socket threads."""
import threading


class QuoteChanges:
    def __init__(self, wake):
        self.wake, self.lock = wake, threading.Lock()
        self.changed = set()

    def mark(self, symbol):
        with self.lock:
            self.changed.add(symbol)
        self.wake.set()

    def take(self):
        with self.lock:
            changed, self.changed = self.changed, set()
        return changed

    def watcher(self, symbol):
        return _QuoteWatcher(self, symbol)


class _QuoteWatcher:
    def __init__(self, owner, symbol):
        self.owner, self.symbol = owner, symbol

    def set(self):
        self.owner.mark(self.symbol)
