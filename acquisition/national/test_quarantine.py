import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from quarantine import closure, parse_relations, counts
from recover import run, require


class QuarantineTests(unittest.TestCase):
    def test_parse_roles_and_order(self):
        self.assertEqual(parse_relations(["r9 v1 Ttype=restriction Mw1@from,n5@via,w2@to,w1@role%20%space"]),
                         {"r9": ("w1", "n5", "w2", "w1")})

    def test_transitive_shared_and_nested(self):
        rels = {"r1": ("w1","w2","n1"), "r2": ("w2","w3"),
                "r3": ("r2","w4"), "r4": ("w8","n1")}
        self.assertEqual(closure(rels, {"w1"}), {"r1","r2","r3","w2","w3","w4"})

    def test_nested_child(self):
        self.assertEqual(closure({"r1": ("w1","r2"), "r2": ("w2",)}, {"w1"}),
                         {"r1","r2","w2"})

    def test_refuse_unsupported(self):
        for rels, missing, limit in [
            ({"r1": ("n1",)}, {"n1"}, 1000),
            ({"r1": ("w2",)}, {"w1"}, 1000),
            ({"r1": ("w1","r9")}, {"w1"}, 1000),
            ({"r1": ("w1","w2")}, {"w1"}, 2)]:
            with self.assertRaises(RuntimeError):
                closure(rels, missing, limit)

    def test_parse_reject(self):
        for lines in (["r1 Ttype=restriction"], ["r1 Mw1"], ["r1 M","r1 M"]):
            with self.assertRaises(RuntimeError):
                parse_relations(lines)

    def test_osmium_real_format(self):
        self.assertIsNotNone(shutil.which("osmium"), "CI requires Osmium")
        with tempfile.TemporaryDirectory() as root:
            p = Path(root)
            (p / "input.opl").write_text(
                "n1 x0 y0\nn2 x1 y1\nn3 x2 y2\n"
                "w2 Thighway=residential Nn1,n2\nw3 Thighway=residential Nn2,n3\n"
                "w8 Thighway=footway Nn1,n3\n"
                "r1 Ttype=restriction,restriction=no_left_turn Mw1@from,n1@via,w2@to\n"
                "r2 Ttype=restriction,restriction=no_right_turn Mw2@from,n2@via,w3@to\n")
            subprocess.run(["osmium","cat",str(p/"input.opl"),"-o",str(p/"input.osm.pbf")],check=True)
            src = p / "input.osm.pbf"
            self.assertEqual(run(["osmium","check-refs","-r","-i",str(src)],p,"before",(0,1)),1)
            self.assertEqual(run(["osmium","getid",str(src),"w1","-f","opl"],p,"absent",(0,1)),1)
            run(["osmium","cat",str(src),"-t","relation","-f","opl"],p,"rels")
            rels = parse_relations((p/"rels.txt").read_text().splitlines())
            removed = closure(rels,{"w1"})
            self.assertEqual(removed,{"w2","w3","r1","r2"})
            (p/"ids.txt").write_text("\n".join(sorted(removed))+"\n")
            dest = p/"clean.osm.pbf"
            run(["osmium","removeid",str(src),"-i",str(p/"ids.txt"),"-o",str(dest)],p,"remove")
            run(["osmium","check-refs","-r","-i",str(dest)],p,"after")
            self.assertEqual(counts(p/"after.stderr"),(3,1,0))
            self.assertEqual(run(["osmium","getid",str(dest),"-i",str(p/"ids.txt"),"-f","opl"],p,"removed",(0,1)),1)
            self.assertFalse((p/"removed.txt").read_text().strip())
            run(["osmium","getid",str(dest),"w8","-f","opl"],p,"kept")
            self.assertTrue((p/"kept.txt").read_text().startswith("w8 "))
