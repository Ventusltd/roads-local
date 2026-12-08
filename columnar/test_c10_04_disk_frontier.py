"""Synthetic disk frontier primitive; not a national closure implementation."""
import sqlite3
import tempfile
import unittest
from pathlib import Path


def step(db):
    """Expand one pending relation, atomically admitting unseen children."""
    with db:
        db.execute('BEGIN IMMEDIATE')
        row = db.execute('SELECT id FROM frontier WHERE done=0 ORDER BY id LIMIT 1').fetchone()
        if row is None:
            return None
        ident = row[0]
        db.execute('INSERT OR IGNORE INTO frontier(id) SELECT child FROM edges WHERE parent=?', (ident,))
        db.execute('UPDATE frontier SET done=1 WHERE id=?', (ident,))
        return ident


class DiskFrontierTest(unittest.TestCase):
    def test_cycle_and_reopen(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'frontier.sqlite'
            db = sqlite3.connect(path)
            try:
                db.executescript('''PRAGMA temp_store=FILE;
                    CREATE TABLE edges(parent INTEGER, child INTEGER,
                        PRIMARY KEY(parent,child)) WITHOUT ROWID;
                    CREATE TABLE frontier(id INTEGER PRIMARY KEY,
                        done INTEGER NOT NULL DEFAULT 0 CHECK(done IN (0,1)));
                    CREATE INDEX pending ON frontier(done,id);
                    INSERT INTO edges VALUES(101,102),(102,103),(103,101),(999,999);
                    INSERT INTO frontier(id) VALUES(101);''')
                self.assertEqual(step(db), 101)
            finally:
                db.close()
            db = sqlite3.connect(path)
            try:
                self.assertEqual(step(db), 102)
                self.assertEqual(step(db), 103)
                self.assertIsNone(step(db))
                self.assertEqual(db.execute('SELECT id,done FROM frontier ORDER BY id').fetchall(),
                                 [(101,1),(102,1),(103,1)])
            finally:
                db.close()


if __name__ == '__main__':
    unittest.main()
