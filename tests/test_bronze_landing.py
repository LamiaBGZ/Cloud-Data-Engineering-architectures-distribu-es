"""Contrôles locaux sans Spark, sans accès réseau et sans écriture de données."""

import ast
from collections import Counter
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


def readers():
    """Charger seulement les lecteurs Python du notebook source Databricks."""
    path = ROOT / "notebooks/01_bronze/04_08_ingestion_landing.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names = {"limits", "weather_cols", "payment_cols", "invoice_cols", "ticket_cols"}
    tree.body = [
        item for item in tree.body
        if isinstance(item, (ast.Import, ast.FunctionDef))
        or isinstance(item, ast.Assign) and item.targets[0].id in names
    ]
    ctx = {"root": ROOT / "landing"}
    exec(compile(tree, str(path), "exec"), ctx)
    return ctx


class BronzeReaders(unittest.TestCase):
    def test_invalid_records(self):
        r = readers()
        for name in ("tickets", "invoices"):
            row, = r[name](b"broken")
            self.assertEqual(row[1], b"broken")
            self.assertTrue(row[-1])
        data = b"reference,facture,date_operation,montant,moyen,statut,libelle\nA,B\n\xff\n"
        rows = list(r["csv_records"](data, r["payment_cols"], False))
        self.assertEqual([x[-1] for x in rows], ["CSV_OR_ENCODING"] * 2)
        self.assertEqual(b"".join(x[1] for x in rows), b"A,B\n\xff\n")
        raw = b'{"index_kwh":1}\n' * 2 + b'bad\n'
        decoded = r["unpack"](r["gzip"].compress(raw))
        self.assertEqual([x[0] for x in decoded], [1, 2, 3])
        self.assertEqual(decoded[-1][3], "INVALID_JSON")
        self.assertEqual(b"".join(x[1] for x in decoded), raw)

    @unittest.skipUnless((ROOT / "landing").is_dir(), "Données locales absentes")
    def test_delivered_files(self):
        r = readers()
        parsers = {
            "meteo": lambda b: r["csv_records"](b, r["weather_cols"], True),
            "paiements": lambda b: r["csv_records"](b, r["payment_cols"], False),
            "factures": r["invoices"], "crm_tickets": r["tickets"], "telemetrie": r["unpack"],
        }
        layouts = Counter()
        for name, parse in parsers.items():
            total = errors = 0
            pattern = "ingest_date=*/*.jsonl.gz" if name == "telemetrie" else "*"
            for path in r["source_paths"](name, pattern):
                data = path.read_bytes()
                records = list(parse(data))
                self.assertEqual(len(records), len({row[0] for row in records}))
                total += len(records)
                if name == "telemetrie":
                    layouts.update(row[4] for row in records)
                    self.assertTrue(b"".join(row[1] for row in records) == r["gzip"].decompress(data))
                    errors += sum(row[2] == "ERROR" for row in records)
                else:
                    errors += sum(row[-1] is not None for row in records)
            self.assertEqual((total, errors), r["limits"][name][1:])
        self.assertEqual(layouts, {"v1": 939496, "v2": 450251, None: 410})


if __name__ == "__main__":
    unittest.main()
