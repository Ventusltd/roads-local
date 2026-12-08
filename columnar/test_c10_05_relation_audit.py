"""C10-05: independently specified closure of a diamond with a cycle."""
import unittest
from unittest.mock import patch

# 21 -> 22/23 -> 24 -> 21; only 24 has a geographical node seed.
# Relation 25 is unconnected. Way 11 is a dependency, not a seed.
MEMBERS = [(21, 'relation', 22), (21, 'relation', 23),
           (22, 'relation', 24), (23, 'relation', 24),
           (24, 'relation', 21), (24, 'node', 1), (23, 'way', 11)]
EXPECTED = {('relations', n) for n in (21, 22, 23, 24)} | {
    ('nodes', 1), ('nodes', 2), ('ways', 11)}
COUNTS = dict(nodes=2, ways=1, relations=5, way_nodes=2, relation_members=7)


class RelationAudit(unittest.TestCase):
    def assert_members(self, rows):
        self.assertEqual(set(rows), EXPECTED)
        self.assertEqual(len(rows), len(EXPECTED))

    def test_oracle_rejects_same_count_missing_dependency(self):
        self.assert_members(list(EXPECTED))
        wrong = EXPECTED - {('relations', 24)} | {('relations', 25)}
        with self.assertRaises(AssertionError):
            self.assert_members(list(wrong))

    def test_inherited_closure_and_dangling_member(self):
        try:
            import duckdb
            from national_topology import relation_closure
        except ModuleNotFoundError as exc:
            self.skipTest(f'integration dependency unavailable: {exc.name}')
        for corrupt in (False, True):
            with self.subTest(corrupt=corrupt), duckdb.connect() as db:
                db.execute('''CREATE SCHEMA src;
                CREATE TABLE src.nodes AS SELECT * FROM (VALUES (1),(2)) t(id);
                CREATE TABLE src.ways AS SELECT 11 AS id;
                CREATE TABLE src.relations AS SELECT range AS id FROM range(21,26);
                CREATE TABLE src.way_nodes AS SELECT * FROM (VALUES (11,1),(11,2)) t(way_id,node_id);
                CREATE TABLE src.relation_members(relation_id BIGINT,member_type VARCHAR,member_id BIGINT);
                CREATE TABLE node_geo AS SELECT 0 crs,0 i,0 j,1 id;
                CREATE TABLE way_geo AS SELECT * FROM node_geo WHERE false;''')
                members = list(MEMBERS)
                if corrupt:
                    members[3] = (23, 'relation', 99)
                db.executemany('INSERT INTO src.relation_members VALUES (?,?,?)', members)
                with patch('national_topology.COUNTS', COUNTS):
                    if corrupt:
                        with self.assertRaisesRegex(ValueError, 'canonical accounting relations'):
                            relation_closure(db)
                    else:
                        relation_closure(db)
                        self.assert_members(db.execute('SELECT kind,id FROM tile_members WHERE crs=0 AND i=0 AND j=0').fetchall())
                        self.assertEqual(db.execute('SELECT count(*) FROM tile_members').fetchone()[0], len(EXPECTED))


if __name__ == '__main__':
    unittest.main()
