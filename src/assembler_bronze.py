"""Assembler le notebook Databricks des étapes 03 à 09, sans embarquer de données."""

import argparse
from pathlib import Path


NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks" / "01_bronze"
HEADER = "# Databricks notebook source\n"
FILES = (
    "03_ingestion_referentiels.py",
    "04_08_ingestion_landing.py",
    "09_controles_bronze.py",
)

REPLAY = """
# COMMAND ----------

before_replay = versions_bronze()
ingest()
for name, frame in [
    ("meteo", small_frame("meteo", "*.csv", weather_cols, lambda data: csv_records(data, weather_cols, True))),
    ("paiements", small_frame("paiements", "*.csv", payment_cols, lambda data: csv_records(data, payment_cols, False))),
    ("factures", small_frame("factures", "*.json", invoice_cols, invoices)),
    ("crm_tickets", small_frame("crm_tickets", "*.xml", ticket_cols, tickets)),
    ("telemetrie", measurements),
]:
    ingest_landing(name, frame)
if before_replay != versions_bronze():
    raise RuntimeError("Versions modifiées pendant le rejeu.")
print("VALIDATION BRONZE OK - 13 versions stables")
"""


def assemble():
    parts = [(NOTEBOOKS / name).read_text(encoding="utf-8").removeprefix(HEADER) for name in FILES]
    source = HEADER + "\n\n# COMMAND ----------\n\n".join(parts) + REPLAY
    compile(source, "VoltaNord_Bronze_03_09.py", "exec")
    return source


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    content = assemble()
    with args.destination.open("x", encoding="utf-8") as output:
        output.write(content)
