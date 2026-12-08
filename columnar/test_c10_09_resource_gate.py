"""C10-09: fail closed before touching source or staging databases."""
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from indexed_way_reader import indexed_rows


class ResourceGate(unittest.TestCase):
    def test_insufficient_headroom_prevents_processing(self):
        floor = 5 * 1024**3
        for free in (0, floor - 1, floor):
            with self.subTest(free=free), tempfile.TemporaryDirectory() as t:
                target = Path(t) / "stage.sqlite"
                source, stats = Mock(), {}
                with patch("indexed_way_reader.shutil.disk_usage",
                           return_value=SimpleNamespace(free=free)) as usage, \
                     patch("indexed_way_reader.sqlite3.connect") as connect:
                    with self.assertRaisesRegex(ValueError, "staging disk headroom"):
                        next(indexed_rows(source, target, 1, 2, stats, floor=floor))
                    usage.assert_called_once_with(target.parent)
                    connect.assert_not_called()
                    source.execute.assert_not_called()
                self.assertFalse(target.exists())
                self.assertEqual(stats, {})
