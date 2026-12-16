import ast
import gzip
import unittest
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / "notebooks/01_bronze/04_bronze_increment.py"
tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8-sig"))
# Charger uniquement les fonctions Python indépendantes de Databricks.
tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef)
             and n.name in {"partition", "unpack", "pending"}]
exec(compile(tree, str(NOTEBOOK), "exec"))


class Increment(unittest.TestCase):
    def test_partition(self):
        root = "/Volumes/workspace/raw/voltanord_sources/"
        self.assertEqual(partition(root, "2026-01-02"), root + "telemetrie/ingest_date=2026-01-02/")
        for day in ("", "2026-02-29", "../", "20260102"):
            with self.assertRaises(ValueError):
                partition(root, day)

    def test_replay(self):
        self.assertEqual(pending({"a": "x"}, {}), ["a"])
        self.assertEqual(pending({"a": "x"}, {"a": "x"}), [])
        self.assertEqual(pending({"a": "x", "b": "x"}, {"a": "x"}), ["b"])
        with self.assertRaises(ValueError):
            pending({"a": "y"}, {"a": "x"})
        with self.assertRaises(ValueError):
            pending({}, {})

    def test_occurrences(self):
        line = b'{"index_kwh":1}\r\n'
        raw = line * 2 + b'{"readings":[]}\n{'
        rows = unpack(gzip.compress(raw))
        self.assertEqual([r[0] for r in rows], [1, 2, 3, 4])
        self.assertEqual([r[4] for r in rows], ["v1", "v1", "v2", None])
        self.assertEqual(rows[-1][3], "INVALID_JSON")
        self.assertEqual(b"".join(r[1] for r in rows), raw)
        with self.assertRaises(ValueError):
            unpack(gzip.compress(b""))
        with self.assertRaises(gzip.BadGzipFile):
            unpack(b"bad")
