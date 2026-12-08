"""Independent SQLite regression for PR13 topology membership UNION semantics."""
import sqlite3
import unittest


class MembershipTest(unittest.TestCase):
    def test_typed_cross_cell_dedup(self):
        # Same numeric ID in three OSM namespaces; repeated node reference.
        fixtures = {
            "node_geo": ("crs,i,j,id", [(0, 1, 2, 7)]),
            "way_geo": ("crs,i,j,id", [(0, 1, 2, 7), (0, 2, 2, 7)]),
            "rel_geo": ("crs,i,j,id", [(0, 1, 2, 7)]),
            "way_nodes": ("way_id,ordinal,node_id", [(7, 0, 7), (7, 1, 7)]),
            "relation_members": ("relation_id,member_type,member_id",
                                 [(7, "way", 7), (7, "node", 7)]),
        }
        expected = [(0, 1, 2, "nodes", 7), (0, 1, 2, "relations", 7),
                    (0, 1, 2, "ways", 7), (0, 2, 2, "nodes", 7),
                    (0, 2, 2, "ways", 7)]
        for reverse in (False, True):
            with self.subTest(reverse=reverse), sqlite3.connect(":memory:") as db:
                db.execute("ATTACH DATABASE ':memory:' AS src")
                for name, (cols, rows) in fixtures.items():
                    table = "src." + name if name in ("way_nodes", "relation_members") else name
                    db.execute(f"CREATE TABLE {table}({cols})")
                    marks = ",".join("?" for _ in rows[0])
                    db.executemany(f"INSERT INTO {table} VALUES ({marks})",
                                   rows[::-1] if reverse else rows)
                db.executescript("""CREATE TABLE all_ways AS SELECT * FROM way_geo UNION
                  SELECT g.crs,g.i,g.j,m.member_id FROM rel_geo g JOIN src.relation_members m
                  ON m.relation_id=g.id AND m.member_type='way';
                  CREATE TABLE all_nodes AS SELECT crs,i,j,id FROM node_geo UNION
                  SELECT g.crs,g.i,g.j,w.node_id FROM all_ways g JOIN src.way_nodes w ON w.way_id=g.id
                  UNION SELECT g.crs,g.i,g.j,m.member_id FROM rel_geo g JOIN src.relation_members m
                  ON m.relation_id=g.id AND m.member_type='node';
                  CREATE TABLE tile_members AS
                  SELECT crs,i,j,'nodes' AS kind,id FROM all_nodes UNION ALL
                  SELECT crs,i,j,'ways',id FROM all_ways UNION ALL SELECT crs,i,j,'relations',id FROM rel_geo;""")
                actual = db.execute("SELECT * FROM tile_members ORDER BY crs,i,j,kind,id").fetchall()
                self.assertEqual(actual, expected)
                self.assertEqual(db.execute("SELECT ordinal,node_id FROM src.way_nodes ORDER BY ordinal").fetchall(), [(0, 7), (1, 7)])


if __name__ == "__main__":
    unittest.main()
