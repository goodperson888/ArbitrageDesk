"""Bounded background housekeeping; never touches order journals or trade evidence."""
import gzip
import json
import logging
import os
import sqlite3
import tempfile
import threading
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.execution.journal import execution_lease
from src.execution.history import OPTIONAL_DIAGNOSTIC_EVENTS

LOG_NAMES = ('execution-runtime.log', 'windows-web.log', 'windows-api.log',
             'web-session.log', 'api-v2.log', 'web.log')
MAX_LOG_BYTES = 10 * 1024 * 1024
LOG_BACKUPS = 5
DIAGNOSTIC_DAYS = 14
ARCHIVE_DAYS = 30


def rotate_log(path, limit=MAX_LOG_BYTES, backups=LOG_BACKUPS):
    """Copy the newest bounded tail, then truncate the same append-only inode.

    Keeping the inode is necessary for child stdout handles on Windows.
    Only ordinary text logs use this; durable order evidence never does.
    Concurrent stdout around truncation is best-effort diagnostic evidence.
    """
    path = Path(path)
    if path.is_symlink() or path.parent.is_symlink() or not path.is_file():
        return False
    if path.stat().st_size <= limit:
        return False
    temporary = None
    try:
        with path.open('r+b') as source:
            size = os.fstat(source.fileno()).st_size
            if size <= limit:
                return False
            source.seek(max(0, size - limit))
            tail = source.read(limit)
            if size > limit and b'\n' in tail:
                tail = tail.split(b'\n', 1)[1]
            fd, name = tempfile.mkstemp(prefix='.rotating-', dir=path.parent)
            temporary = Path(name)
            with os.fdopen(fd, 'wb') as out:
                out.write(tail)
                out.flush()
                os.fsync(out.fileno())
            for number in range(backups - 1, 0, -1):
                old = path.with_name(path.name + '.' + str(number))
                new = path.with_name(path.name + '.' + str(number + 1))
                if old.is_symlink() or new.is_symlink():
                    raise OSError('Unsafe log archive')
                if old.exists():
                    os.replace(old, new)
            newest = path.with_name(path.name + '.1')
            if newest.is_symlink():
                raise OSError('Unsafe log archive')
            os.replace(temporary, newest)
            temporary = None
            source.truncate(0)
        return True
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def archive_diagnostics(root, cursor=0, now=None, batch=1000):
    """Archive only expired observations carrying no position/execution identity.

    Walk bounded primary-key pages, with no full-table count/sort or VACUUM.
    A busy database immediately skips the deletion. Linked trade diagnostics,
    receipts, intents, account state and duplicate prevention stay untouched.
    """
    root = Path(root)
    path = root / 'data/hedge_events.sqlite'
    if path.is_symlink() or path.parent.is_symlink() or not path.is_file():
        return cursor, 0, True
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=DIAGNOSTIC_DAYS)
    selected, total = [], 0
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=rw', uri=True, timeout=0)) as db:
        rows = db.execute('SELECT id,timestamp,event,length(detail) FROM events WHERE id>? ORDER BY id LIMIT ?',
                          (cursor, batch)).fetchall()
        for seq, stamp, event, length in rows:
            if event not in OPTIONAL_DIAGNOSTIC_EVENTS or length is None or length > 262144:
                cursor = seq
                continue
            if total + length > 1024 * 1024:
                break
            cursor = seq
            try:
                observed = datetime.fromisoformat(stamp.replace('Z', '+00:00')).astimezone(timezone.utc)
            except (ValueError, TypeError, AttributeError):
                continue
            if observed >= cutoff:
                continue
            raw = db.execute('SELECT detail FROM events WHERE id=?', (seq,)).fetchone()
            if raw is None:
                continue
            try:
                detail = json.loads(raw[0])
            except (ValueError, TypeError):
                continue
            if not isinstance(detail, dict) or detail.get('position_id') or detail.get('execution_id'):
                continue
            total += length
            selected.append(dict(id=seq, timestamp=stamp, event=event, detail=detail))
        if not selected:
            return cursor, 0, len(rows) < batch
        directory = root / 'logs/diagnostic-archive'
        if directory.is_symlink() or directory.parent.is_symlink():
            raise OSError('Unsafe archive directory')
        directory.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix=now.strftime('%Y%m%d-'), suffix='.jsonl.gz', dir=directory)
        archive = Path(name)
        try:
            with os.fdopen(fd, 'wb') as out:
                with gzip.GzipFile(fileobj=out, mode='wb') as packed:
                    for row in selected:
                        packed.write((json.dumps(row, ensure_ascii=False, allow_nan=False) + '\n').encode('utf-8'))
                out.flush()
                os.fsync(out.fileno())
            with db:
                db.execute('BEGIN IMMEDIATE')
                db.executemany('DELETE FROM events WHERE id=?', ((row['id'],) for row in selected))
        except BaseException:
            archive.unlink(missing_ok=True)
            raise
    return cursor, len(selected), len(rows) < batch


class Maintenance:
    def __init__(self, root):
        self.root = Path(root)
        self.stop = threading.Event()
        self.cursor = 0
        self.next_history = 0
        self.next_cleanup = 0
        self.next_warning = 0
        self.thread = threading.Thread(target=self._run, name='local-housekeeping', daemon=True)

    def tick(self):
        with execution_lease(self.root / '.run/maintenance.lock'):
            for name in LOG_NAMES:
                rotate_log(self.root / 'logs' / name)
            now = time.monotonic()
            if now >= self.next_history:
                self.cursor, _, complete = archive_diagnostics(self.root, self.cursor)
                if complete:
                    self.cursor = 0
                    self.next_history = now + 3600
            if now >= self.next_cleanup:
                directory = self.root / 'logs/diagnostic-archive'
                if directory.is_dir() and not directory.is_symlink():
                    cutoff = time.time() - ARCHIVE_DAYS * 86400
                    for path in directory.glob('*.jsonl.gz'):
                        if not path.is_symlink() and path.stat().st_mtime < cutoff:
                            path.unlink()
                self.next_cleanup = now + 21600

    def _run(self):
        while not self.stop.wait(30):
            try:
                self.tick()
            except (OSError, sqlite3.Error, ValueError, RuntimeError) as error:
                # Housekeeping never takes down services or an execution worker.
                now = time.monotonic()
                if now >= self.next_warning:
                    logging.getLogger(__name__).warning('Local housekeeping deferred (%s)', type(error).__name__)
                    self.next_warning = now + 3600

    def start(self):
        self.thread.start()
        return self

    def close(self):
        self.stop.set()
        self.thread.join(timeout=1)
