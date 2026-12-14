# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Référentiels géographiques et météo en Bronze
# MAGIC Lot initial immuable. Exécuter un seul chargement à la fois.

# COMMAND ----------

from collections import Counter
import csv
from hashlib import sha256
from pathlib import Path
import re

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BinaryType, LongType, StringType, StructField, StructType, TimestampType,
)

dbutils.widgets.text("target_catalog", "workspace", "Catalogue cible")
dbutils.widgets.text("source_directory", "/Volumes/workspace/raw/voltanord_sources/referentiels/", "Dossier CSV")
catalog = dbutils.widgets.get("target_catalog").strip()
directory = Path(dbutils.widgets.get("source_directory").strip())
if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", catalog):
    raise ValueError("Catalogue invalide.")
if directory.parts[:2] != ("/", "Volumes") or len(directory.parts) < 6 or ".." in directory.parts:
    raise ValueError("Utiliser /Volumes/catalogue/schema/volume/dossier.")
namespace = f"`{catalog}`.`bronze`"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contrats de lecture et conservation des rejets
# MAGIC Un enregistrement par ligne physique. Les octets incluent le terminateur de ligne.

# COMMAND ----------

DEPTS = "ref_departements_regions"
STATIONS = "ref_stations_meteo"
COLUMNS = {
    DEPTS: ["code_departement", "code_region", "nom_region"],
    STATIONS: ["num_poste", "nom_usuel", "code_region", "lat", "lon"],
}
EXPECTED = {DEPTS: 50, STATIONS: 12}


def bronze_schema(columns):
    return StructType([StructField(c, StringType()) for c in columns] + [
        StructField("source_file", StringType()),
        StructField("source_line", LongType()),
        StructField("file_sha256", StringType()),
        StructField("raw_line", BinaryType()),
        StructField("parse_status", StringType()),
        StructField("parse_error", StringType()),
    ])


def parse_line(raw, width):
    try:
        text = raw.decode("utf-8")
        values = next(csv.reader([text], delimiter=",", strict=True))
        if len(values) == width:
            return tuple(values), None
        error = "COLUMN_COUNT"
    except UnicodeDecodeError:
        error = "INVALID_UTF8"
    except csv.Error:
        error = "INVALID_CSV"
    return (None,) * width, error


def read_file(path, columns):
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise RuntimeError(f"{path.name} : lecture impossible ({type(exc).__name__}).") from None
    lines = data.splitlines(keepends=True)
    if len(lines) < 2:
        raise ValueError(f"{path.name} : fichier vide ou sans données.")
    header, error = parse_line(lines[0].removeprefix(b"\xef\xbb\xbf"), len(columns))
    if error or header != tuple(columns):
        raise ValueError(f"{path.name} : en-tête invalide ({error or 'HEADER_MISMATCH'}).")
    digest = sha256(data).hexdigest()
    rows = []
    for number, raw in enumerate(lines[1:], 2):
        values, error = parse_line(raw, len(columns))
        rows.append((*values, str(path), number, digest, raw, "ERROR" if error else "OK", error))
    return rows

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contrôles agrégés sans correction des valeurs

# COMMAND ----------

def coordinate_ok(value, bound):
    try:
        return -bound <= float(value) <= bound
    except ValueError:
        return False


def quality(batches):
    issues = {}
    regions = {}
    for name, rows in batches.items():
        valid = [r[:len(COLUMNS[name])] for r in rows if r[-2] == "OK"]
        keys = [r[0] for r in valid]
        region_index = COLUMNS[name].index("code_region")
        regions[name] = {r[region_index] for r in valid}
        key_pattern = r"[0-9]{2}" if name == DEPTS else r"[0-9]{8}"
        stats = {
            "écart de volume": len(rows) - EXPECTED[name],
            "rejets": len(rows) - len(valid),
            "doublons complets": len(valid) - len(set(valid)),
            "clés répétées": len(keys) - len(set(keys)),
            "champs vides": sum(not v.strip() for r in valid for v in r),
            "espaces périphériques": sum(v != v.strip() for r in valid for v in r),
            "codes invalides": sum(
                not re.fullmatch(key_pattern, r[0]) or not re.fullmatch(r"[0-9]{2}", r[region_index])
                for r in valid
            ),
            "écart de régions": len(regions[name]) - 12,
        }
        if name == STATIONS:
            stats["stations régionales supplémentaires"] = len(valid) - len(regions[name])
            stats["coordonnées invalides"] = sum(
                not coordinate_ok(r[3], 90) or not coordinate_ok(r[4], 180) for r in valid
            )
        else:
            pairs = {(r[1], r[2]) for r in valid}
            stats["associations régionales ambiguës"] = len(pairs) - min(
                len(regions[name]), len({r[2] for r in valid})
            )
        print(name, "lignes", len(rows), "régions", len(regions[name]), stats)
        print(name, "motifs de rejet", dict(Counter(r[-1] for r in rows if r[-1])))
        issues[name] = any(stats.values())
    difference = len(regions[DEPTS] ^ regions[STATIONS])
    print("Codes région présents dans un seul référentiel", difference)
    return any(issues.values()) or difference > 0


batches = {name: read_file(directory / f"{name}.csv", cols) for name, cols in COLUMNS.items()}
has_issues = quality(batches)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vérifier les deux cibles avant toute écriture

# COMMAND ----------

def read_target(table, schema, size):
    if spark.sql(f"DESCRIBE DETAIL {table}").select("format").first()[0] != "delta":
        raise ValueError(f"{table} : format incompatible.")
    frame = spark.table(table)
    expected_schema = StructType([*schema.fields, StructField("ingestion_timestamp", TimestampType())])
    if frame.schema.simpleString() != expected_schema.simpleString():
        raise ValueError(f"{table} : schéma incompatible.")
    rows = frame.limit(size + 1).collect()
    if any(row.ingestion_timestamp is None for row in rows):
        raise ValueError(f"{table} : horodatage absent.")
    # Selon le client Spark, BinaryType peut revenir sous forme de bytearray.
    return Counter(
        tuple(bytes(row[c]) if c == "raw_line" else row[c] for c in schema.fieldNames())
        for row in rows
    )


def ingest():
    pending = []
    for name, columns in COLUMNS.items():
        table = f"{namespace}.`{name}`"
        schema = bronze_schema(columns)
        rows = batches[name]
        existing = read_target(table, schema, len(rows)) if spark.catalog.tableExists(table) else None
        if existing:
            if existing != Counter(rows):
                raise ValueError(f"{name} : lot divergent, aucune écriture.")
            print(name, "rejeu identique vérifié, lignes", len(rows))
        else:
            pending.append((table, schema, rows))

    for table, schema, rows in pending:
        frame = spark.createDataFrame(rows, schema).withColumn("ingestion_timestamp", F.current_timestamp())
        frame.write.format("delta").mode("append").saveAsTable(table)
        if read_target(table, schema, len(rows)) != Counter(rows):
            raise RuntimeError(f"{table} : contenu différent après écriture.")
        print(table, "lignes vérifiées après écriture", len(rows))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Charger et contrôler le lot dans le schéma Bronze existant

# COMMAND ----------

ingest()
if has_issues:
    raise RuntimeError("Écarts qualité détectés. Lignes conservées en Bronze, consulter les agrégats.")
