"""A03 physical partition regression against independent closed-box oracle."""
import random
import unittest
from fractions import Fraction

from physical_partition import PITCH_MM as P, segment_tiles, select_tiles


def oracle(a,b):
    """Brute-force Liang-Barsky exact rational interval clipping."""
    cells=set()
    for i in range(min(a[0],b[0])//P-1,max(a[0],b[0])//P+1):
        for j in range(min(a[1],b[1])//P-1,max(a[1],b[1])//P+1):
            lo,hi=Fraction(0),Fraction(1)
            for u,v,l,h in ((a[0],b[0],i*P,(i+1)*P),
                            (a[1],b[1],j*P,(j+1)*P)):
                if u==v:
                    if not l<=u<=h:
                        lo,hi=1,0
                        break
                else:
                    s,t=sorted((Fraction(l-u,v-u),Fraction(h-u,v-u)))
                    lo,hi=max(lo,s),min(hi,t)
            if lo<=hi:
                cells.add((i,j))
    return cells


class PhysicalPartitionTest(unittest.TestCase):
    def test_intermediate_cells(self):
        self.assertEqual(segment_tiles((1,1),(3*P+1,1)),
                         {(i,0) for i in range(4)})

    def test_corner_closed_cells(self):
        self.assertEqual(segment_tiles((P,P),(P,P)),
                         {(0,0),(0,1),(1,0),(1,1)})

    def test_seam_both_sides(self):
        self.assertEqual(segment_tiles((P,1),(P,2*P-1)),
                         {(0,0),(1,0),(0,1),(1,1)})

    def test_negative_coordinates(self):
        self.assertEqual(segment_tiles((-P-1,-1),(1,-1)),
                         {(-2,-1),(-1,-1),(0,-1)})

    def test_independent_oracle(self):
        rng=random.Random(301)
        choices=[-3*P,-P-1,-P,-1,0,1,P-1,P,P+1,3*P]
        for n in range(2000):
            a=tuple(rng.choice(choices) if n%2 else rng.randint(-4*P,4*P) for _ in range(2))
            b=tuple(rng.choice(choices) if n%2 else rng.randint(-4*P,4*P) for _ in range(2))
            with self.subTest(n=n,a=a,b=b):
                expected=oracle(a,b)
                self.assertEqual(segment_tiles(a,b),expected)
                self.assertEqual(segment_tiles(b,a),expected)

    def test_budget(self):
        with self.assertRaisesRegex(ValueError,"budget"):
            segment_tiles((1,1),(100*P,1),limit=5)

    def fixture(self):
        # Coordinates are valid dummy lon/lat; projection is injected.
        return {"nodes":[{"id":"1","lon":0.1,"lat":0.1},
                         {"id":"2","lon":3.1,"lat":0.1},
                         {"id":"3","lon":3.1,"lat":1.1},
                         {"id":"4","lon":0.1,"lat":1.1}],
                "ways":[{"id":"11","nodes":["1","2"],"tags":{"highway":"footway"}},
                        {"id":"12","nodes":["2","3"],"tags":{"highway":"primary"}},
                        {"id":"13","nodes":["1","4"],"tags":{"highway":"path"}}],
                "relations":[{"id":"21","members":[{"type":"way","ref":"11","role":"from"},
                    {"type":"node","ref":"2","role":"via"},
                    {"type":"way","ref":"12","role":"to"}],"tags":{"type":"restriction"}}]}

    def project(self,x,y):
        return x*2048,y*2048

    def test_complete_way_and_relation_dependency(self):
        data=self.fixture()
        tiles=select_tiles(data,{"11","13"},self.project,requested={(1,0)})
        t=tiles[(1,0)]
        self.assertEqual(t["primary_way_ids"],["11"])
        self.assertEqual(t["dependency_way_ids"],["12"])
        self.assertEqual([r["id"] for r in t["topology"]["nodes"]],["1","2","3"])
        self.assertEqual(t["topology"]["ways"],data["ways"][:2])
        self.assertEqual(t["topology"]["relations"],data["relations"])

    def test_same_original_identity_across_tiles(self):
        tiles=select_tiles(self.fixture(),{"11"},self.project)
        self.assertEqual(set(tiles),{(0,0),(1,0),(2,0),(3,0)})
        self.assertTrue(all(t["topology"]==tiles[(0,0)]["topology"] for t in tiles.values()))

    def test_missing_node_rejected(self):
        data=self.fixture()
        data["nodes"].pop(0)
        with self.assertRaisesRegex(ValueError,"incomplete original way"):
            select_tiles(data,{"11"},self.project)

    def test_unresolved_relation_rejected(self):
        data=self.fixture()
        data["relations"][0]["members"][1]["ref"]="99"
        with self.assertRaisesRegex(ValueError,"unresolved"):
            select_tiles(data,{"11"},self.project)

    def test_conflicting_duplicate_rejected(self):
        data=self.fixture()
        data["nodes"].append(dict(data["nodes"][0],lat=1.5))
        with self.assertRaisesRegex(ValueError,"conflicting"):
            select_tiles(data,{"11"},self.project)

    def test_identical_duplicate_deduplicated(self):
        data=self.fixture()
        data["ways"].append(data["ways"][0].copy())
        self.assertEqual(select_tiles(data,{"11"},self.project),
                         select_tiles(self.fixture(),{"11"},self.project))


if __name__=="__main__":
    unittest.main()
