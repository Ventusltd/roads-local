import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from bounded_owner_audit import audit_rows, audit_owned

ID = 9007199254740997
ROWS = [(0,-8,0,'ways',ID,False,False), (1,-5,0,'ways',ID,True,False),
        (0,9,-3,'ways',ID,True,True), (0,9,-2,'ways',ID,True,False),
        (0,-9,0,'nodes',ID,False,True), (1,-9,0,'nodes',ID,False,False)]

class Audit(unittest.TestCase):
    def run_audit(self, candidate, source=None):
        with tempfile.TemporaryDirectory() as t:
            return audit_rows((r[:6] for r in ROWS) if source is None else source,
                              iter(candidate), Path(t)/'audit.sqlite', block=2, floor=0)
    def test_exact_unordered(self):
        receipt = self.run_audit(reversed(ROWS))
        canonical = sorted(ROWS, key=lambda r:(r[3],r[4],*r[:3]))
        digest = hashlib.sha256(''.join(json.dumps(r,separators=(',',':'))+'\n' for r in canonical).encode()).hexdigest()
        self.assertEqual((receipt['rows'],receipt['owners'],receipt['sha256']), (6,2,digest))
    def test_geometry_first_and_tie_break(self):
        for wrong in (0,1,3):
            bad = ROWS.copy();bad[2]=(*bad[2][:-1],False);bad[wrong]=(*bad[wrong][:-1],True)
            with self.subTest(wrong=wrong), self.assertRaisesRegex(ValueError,'wrong primary'):
                self.run_audit(bad)
    def test_same_count_dependency_alias(self):
        bad=ROWS.copy();bad[1]=(*bad[1][:4],ID+1,*bad[1][5:])
        with self.assertRaisesRegex(ValueError,'membership identity'):
            self.run_audit(bad)
    def test_same_count_changed_geometry(self):
        bad=ROWS.copy();bad[0]=(*bad[0][:5],True,False)
        with self.assertRaisesRegex(ValueError,'membership identity'):
            self.run_audit(bad)
    def test_missing_dependency(self):
        with self.assertRaisesRegex(ValueError,'membership identity'):
            self.run_audit(ROWS[:-1])
    def test_duplicate(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.run_audit(ROWS+[ROWS[0]])
    def test_duplicate_source(self):
        with self.assertRaises(sqlite3.IntegrityError):
            self.run_audit(ROWS,[r[:6] for r in ROWS+[ROWS[0]]])
    def test_wrong_type(self):
        bad=ROWS.copy();bad[0]=(*bad[0][:4],float(ID),*bad[0][5:])
        with self.assertRaisesRegex(ValueError,'invalid typed'):
            self.run_audit(bad)
    def test_low_disk_before_iteration(self):
        def forbidden():
            raise AssertionError('source consumed');yield
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'audit.sqlite'
            with self.assertRaisesRegex(ValueError,'disk headroom'):
                audit_rows(forbidden(), forbidden(), p, floor=10**30)
            self.assertFalse(p.exists())
    def test_existing_scratch_not_reused(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'audit.sqlite';p.write_bytes(b'old')
            with self.assertRaises(FileExistsError):
                audit_rows([],[],p,floor=0)
            self.assertEqual(p.read_bytes(),b'old')
    def test_actual_reducer(self):
        try:
            import duckdb
            from indexed_ownership import reduce_owners
        except ModuleNotFoundError as exc:
            self.skipTest(f'pinned dependency unavailable: {exc.name}')
        with tempfile.TemporaryDirectory() as t, duckdb.connect() as d:
            p=Path(t)
            d.execute('CREATE TABLE membership(crs UTINYINT,i INTEGER,j INTEGER,kind VARCHAR,id BIGINT,geometric BOOLEAN)')
            d.executemany('INSERT INTO membership VALUES (?,?,?,?,?,?)',[r[:6] for r in ROWS])
            reduce_owners(d,p/'stage',block=2,floor=0)
            self.assertEqual(audit_owned(d,p/'ok.sqlite',block=2,floor=0)['owners'],2)
            d.execute("UPDATE owned SET primary_owner=NOT primary_owner WHERE kind='ways' AND crs=0 AND i=9")
            with self.assertRaisesRegex(ValueError,'wrong primary'):
                audit_owned(d,p/'bad.sqlite',block=2,floor=0)
