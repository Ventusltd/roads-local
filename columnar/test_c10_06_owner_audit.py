"""Independent streaming ownership oracle for PR13 owned row schema."""
from itertools import groupby
import unittest


def verify_stream(rows):
    """Consume typed-ID ordered rows; constant state per group, no sorting."""
    previous = None
    for key, group in groupby(rows, key=lambda r: (r[3], r[4])):
        if previous is not None and key <= previous:
            raise ValueError("typed identity order")
        previous = key
        best = marked = None
        count = 0
        for crs, i, j, kind, ident, geometric, owner in group:
            rank = (not geometric, crs, i, j)
            if best is None or rank < best:
                best = rank
            if owner:
                count += 1
                marked = rank
        if count != 1 or marked != best:
            raise ValueError(f"wrong primary ownership: {key}")


class OwnerAuditTest(unittest.TestCase):
    def test_same_count_swapped_primary(self):
        ident = 9007199254740997
        rows = [(0, -9, 0, "nodes", ident, False, True),
                (0, -8, 0, "ways", ident, False, False),
                (1, -5, 0, "ways", ident, True, False),
                (0, 9, -3, "ways", ident, True, True)]
        verify_stream(iter(rows))
        for wrong in (1, 2):
            bad = list(rows)
            bad[3] = (*bad[3][:-1], False)
            bad[wrong] = (*bad[wrong][:-1], True)
            self.assertEqual(len(bad), len(rows))
            self.assertEqual(sum(r[-1] for r in bad), sum(r[-1] for r in rows))
            with self.assertRaisesRegex(ValueError, "wrong primary ownership"):
                verify_stream(iter(bad))
