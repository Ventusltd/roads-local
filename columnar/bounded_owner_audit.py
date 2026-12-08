"""Independent bounded PR13 ownership audit; no DuckDB ordering or window."""
import hashlib
import json
import shutil
import sqlite3
from contextlib import closing
from itertools import zip_longest
from pathlib import Path

KEY = 'kind,id,crs,i,j'
FIELDS = 'crs,i,j,kind,id,geometric'
KINDS = ('nodes', 'ways', 'relations')


def _valid(row, candidate):
    if len(row) != 6 + candidate:
        raise ValueError('row width')
    crs, i, j, kind, ident, geo = row[:6]
    if (type(crs) is not int or crs not in (0, 1) or
            any(type(v) is not int or not -2**31 <= v < 2**31 for v in (i, j)) or
            kind not in KINDS or type(ident) is not int or not 0 < ident < 2**63 or
            type(geo) is not bool or (candidate and type(row[6]) is not bool)):
        raise ValueError('invalid typed membership')
    return (kind, ident, crs, i, j, int(geo), *([int(row[6])] if candidate else []))


def audit_rows(source, candidate, scratch, *, block=8192, floor=5*1024**3):
    """Unordered DB-API iterables -> independent on-disk exact reconciliation.

    Scratch must not exist. Failure preserves scratch as non-admissible evidence.
    Inputs must be stable snapshots of membership and owned, respectively.
    """
    scratch = Path(scratch)
    if not 0 < block <= 8192 or floor < 0:
        raise ValueError('resource bounds')
    def space():
        if shutil.disk_usage(scratch.parent).free <= floor:
            raise ValueError('audit disk headroom')
    space()
    # Exclusive creation: do not reopen or reuse a partial audit.
    with scratch.open('xb'):
        pass
    with closing(sqlite3.connect(scratch)) as db:
        db.executescript('''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
            PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;
            CREATE TABLE expected(kind TEXT,id INTEGER,crs INTEGER,i INTEGER,j INTEGER,
                geometric INTEGER NOT NULL,PRIMARY KEY(kind,id,crs,i,j)) WITHOUT ROWID;
            CREATE TABLE actual(kind TEXT,id INTEGER,crs INTEGER,i INTEGER,j INTEGER,
                geometric INTEGER NOT NULL,owner INTEGER NOT NULL,
                PRIMARY KEY(kind,id,crs,i,j)) WITHOUT ROWID;''')
        for table, rows, actual in (('expected', source, False), ('actual', candidate, True)):
            pending = []
            sql = f'INSERT INTO {table} VALUES (' + ','.join('?' for _ in range(6+actual)) + ')'
            def flush():
                if pending:
                    space()
                    with db:
                        db.executemany(sql, pending)
                    pending.clear()
            for row in rows:
                pending.append(_valid(row, actual))
                if len(pending) == block:
                    flush()
            flush()
        for table in ('expected', 'actual'):
            plan = db.execute(f'EXPLAIN QUERY PLAN SELECT * FROM {table} ORDER BY {KEY}').fetchall()
            if any('TEMP B-TREE' in str(p).upper() for p in plan):
                raise ValueError('unexpected sort')
        n = owners = 0
        previous = best = marked = None
        marks = 0
        h = hashlib.sha256()
        def finish():
            if previous is not None and (marks != 1 or best != marked):
                raise ValueError(f'wrong primary ownership: {previous}')
        left = db.execute(f'SELECT * FROM expected ORDER BY {KEY}')
        right = db.execute(f'SELECT * FROM actual ORDER BY {KEY}')
        for a, b in zip_longest(left, right):
            if a is None or b is None or a != b[:6]:
                raise ValueError('membership identity or geometry mismatch')
            kind, ident, crs, i, j, geo, owner = b
            key = (kind, ident)
            if key != previous:
                finish()
                previous, best, marked, marks = key, None, None, 0
            rank = (not geo, crs, i, j)
            if best is None or rank < best:
                best = rank
            if owner:
                marks += 1
                marked = rank
            n += 1
            owners += owner
            row = (crs, i, j, kind, ident, bool(geo), bool(owner))
            h.update((json.dumps(row, separators=(',', ':'))+'\n').encode())
        finish()
        if not n:
            raise ValueError('empty membership')
    return dict(rows=n, owners=owners, sha256=h.hexdigest(), scratch_bytes=scratch.stat().st_size)


def audit_owned(db, scratch, **kwargs):
    """PR13 actual table adapter; sequential scans avoid global SQL sorts."""
    def scan(sql):
        cur = db.execute(sql)
        while True:
            rows = cur.fetchmany(kwargs.get('block', 8192))
            if not rows:
                return
            yield from rows
    return audit_rows(scan(f'SELECT {FIELDS} FROM membership'),
                      scan(f'SELECT {FIELDS},primary_owner FROM owned'), scratch, **kwargs)
