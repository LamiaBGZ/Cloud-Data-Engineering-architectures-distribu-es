# Databricks notebook source
# MAGIC %md
# MAGIC # 09 — Contrôles Bronze en lecture seule
# MAGIC Les versions Delta doivent rester stables lors du rejeu du lot.

# COMMAND ----------

from pyspark.sql import functions as F

expected_bronze = {
    "customers": (456, 1, None), "sites": (502, 1, None), "meters": (512, 1, None),
    "contracts": (443, 1, None), "tariffs": (6, 1, None), "cdc_contracts": (162, 86, 0),
    "ref_departements_regions": (50, 1, 0), "ref_stations_meteo": (12, 1, 0),
    "meteo": (1440, 4, 0), "paiements": (1850, 5, 0), "factures": (1895, 4, 0),
    "crm_tickets": (324, 2, 0), "telemetrie": (1390157, 250, 410),
}


def versions_bronze():
    return {name: spark.sql(f"DESCRIBE HISTORY workspace.bronze.{name} LIMIT 1")
            .select("version").first()[0] for name in expected_bronze}


def control_bronze():
    failures = []
    for name, (size, files, rejects) in expected_bronze.items():
        table = "workspace.bronze." + name
        frame = spark.table(table)
        checks = [F.count("*"), F.countDistinct("source_file"), F.count("ingestion_timestamp"),
                  F.count("source_file")]
        expected_counts = [size, files, size, size]
        if rejects is not None:
            pos = "source_line" if "source_line" in frame.columns else "source_row"
            checks.extend([F.countDistinct("source_file", pos),
                           F.count(F.when(F.col("parse_status") == "OK", 1)),
                           F.count(F.when((F.col("parse_status") == "ERROR") & F.col("parse_error").isNotNull(), 1))])
            expected_counts.extend([size, size - rejects, rejects])
        observed = list(frame.agg(*checks).first())
        print(name, "lignes, fichiers, horodatages, provenances puis clés, valides, rejets", observed)
        if observed != expected_counts:
            failures.append(name)
    if failures:
        raise ValueError("Écarts Bronze : " + ", ".join(failures))
    print("Bronze vérifiée", len(expected_bronze), "tables", sum(x[0] for x in expected_bronze.values()), "lignes")


control_bronze()
print("Versions Delta", versions_bronze())
