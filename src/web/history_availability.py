"""Read-only chart history extent; never participates in trading decisions."""
from contextlib import closing
from pathlib import Path
import sqlite3
import time

from src.web.history_cache import ProjectionCache


_cache = ProjectionCache(capacity=128)
DAY = 86400


def history_availability(path, symbol, pair=None, venues=()):
    path = Path(path)
    now = int(time.time())
    venues = tuple(sorted(set(venues)))
    identity = (str(path.resolve()), symbol, pair, venues)

    def read():
        result = dict(first_timestamp=None, last_timestamp=None,
                      retention_seconds=90 * DAY, measured_at=now)
        if not path.exists():
            return result
        bounds = []
        with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro',
                                    uri=True, timeout=.2)) as db:
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            # No COUNT or history payload: only the extent for this symbol
            # and selected routes, cached for one minute across page requests.
            for table, stamp, retention, condition in (
                ('observations', 'ts', 7 * DAY, 'gross_bps IS NOT NULL'),
                ('observation_rollups', 'last_ts', 30 * DAY,
                 'bucket_seconds=300 AND sample_count>0'),
                ('observation_rollups', 'last_ts', 90 * DAY,
                 'bucket_seconds=3600 AND sample_count>0'),
            ):
                if table not in tables:
                    continue
                clauses = ['symbol=?', 'ts>=?', f'{stamp}>=?', f'{stamp}<=?', condition]
                bucket = 30 if table == 'observations' else 300 if retention == 30*DAY else 3600
                cutoff = now-retention
                params = [symbol, cutoff//bucket*bucket, cutoff, now]
                if venues:
                    placeholders = ','.join('?' for _ in venues)
                    clauses.extend([f'buy_venue IN ({placeholders})',
                                    f'sell_venue IN ({placeholders})'])
                    params.extend(venues + venues)
                # The (symbol,pair_key,ts) index can stop at the first/last
                # usable row. MIN/MAX with payload predicates would visit
                # every raw row just to display this small UI hint.
                routes = [pair] if pair else [row[0] for row in db.execute(
                    f'SELECT DISTINCT pair_key FROM {table} WHERE symbol=?', (symbol,))]
                for route in routes:
                    query = f'SELECT {stamp} FROM {table} WHERE ' + ' AND '.join(clauses) + ' AND pair_key=?'
                    endpoints = [db.execute(query + f' ORDER BY ts {order} LIMIT 1',
                                            params+[route]).fetchone() for order in ('ASC','DESC')]
                    if all(row and row[0] is not None for row in endpoints):
                        bounds.append((endpoints[0][0],endpoints[1][0]))
        if bounds:
            result.update(first_timestamp=min(row[0] for row in bounds),
                          last_timestamp=max(row[1] for row in bounds))
        return result

    return _cache.get(identity, now // 60, read)
