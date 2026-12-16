# Databricks notebook source
# MAGIC %md
# MAGIC # S5 — Ingestion quotidienne des relevés bruts
# MAGIC Après le chargement initial. Une seule exécution à la fois, fichiers déposés définitivement.

# COMMAND ----------

import json
from datetime import date
from pyspark.sql import functions as F
from delta.tables import DeltaTable

dbutils.widgets.text("ingest_date", "")
dbutils.widgets.text("landing_root", "/Volumes/workspace/raw/voltanord_sources/")
target = "workspace.bronze.telemetrie"

# COMMAND ----------

def partition(root, day):
    if not day or date.fromisoformat(day).isoformat() != day:
        raise ValueError("ingest_date obligatoire au format AAAA-MM-JJ")
    if root.rstrip("/") != "/Volumes/workspace/raw/voltanord_sources":
        raise ValueError("Volume inattendu")
    return f"{root.rstrip('/')}/telemetrie/ingest_date={day}/"


def unpack(content):
    import gzip
    import json
    decoded = []
    for i, line in enumerate(gzip.decompress(content).splitlines(keepends=True), 1):
        try:
            obj = json.loads(line)
            if not isinstance(obj, dict):
                raise ValueError()
            version = "v2" if "readings" in obj else "v1" if "index_kwh" in obj else "unknown"
            decoded.append((i, line, "OK", None, version))
        except ValueError:
            decoded.append((i, line, "ERROR", "INVALID_JSON", None))
    if not decoded:
        raise ValueError("Fichier gzip vide")
    return decoded


def pending(incoming, existing):
    if not incoming:
        raise ValueError("Aucun fichier reçu")
    if any(existing[k] != incoming[k] for k in existing.keys() & incoming.keys()):
        raise ValueError("Fichier déjà chargé avec une autre empreinte")
    return sorted(incoming.keys() - existing.keys())


# COMMAND ----------

day = dbutils.widgets.get("ingest_date")
folder = partition(dbutils.widgets.get("landing_root"), day)
delta = DeltaTable.forName(spark, target)
decode = F.udf(unpack, "array<struct<source_row:bigint,raw_payload:binary,parse_status:string,parse_error:string,firmware_layout:string>>")
files = (spark.read.format("binaryFile").option("recursiveFileLookup", "true")
         .option("pathGlobFilter", "*.jsonl.gz").load(folder))
batch = (files.select(F.col("path").alias("source_file"),
                      F.sha2("content", 256).alias("file_sha256"),
                      F.explode(decode("content")).alias("record"))
         .select("source_file", "file_sha256", "record.*"))
# Même clé pour /Volumes/... et dbfs:/Volumes/...
def canonical(frame):
    return frame.withColumn("source_file", F.regexp_replace("source_file", "^dbfs:", ""))


def manifest(frame):
    rows = frame.select("source_file", "file_sha256").distinct().collect()
    result = {r.source_file: r.file_sha256 for r in rows}
    if len(result) != len(rows):
        raise ValueError("Plusieurs empreintes pour un même chemin")
    return result


def stored():
    return (canonical(spark.table(target).drop("ingestion_timestamp"))
            .filter(F.col("source_file").startswith(folder)))


def verify(expected, actual):
    if expected.exceptAll(actual).limit(1).count() or actual.exceptAll(expected).limit(1).count():
        raise ValueError("Divergence des occurrences physiques ou du contenu")


# COMMAND ----------

incoming = manifest(canonical(batch))
existing = manifest(stored())
new_paths = pending(incoming, existing)
known = sorted(incoming.keys() & existing.keys())
if known:
    match = F.col("source_file").isin(known)
    verify(canonical(batch).filter(match), stored().filter(match))

stats = batch.agg(F.count("*").alias("total"),
                  F.count_if(F.col("parse_status") == "ERROR").alias("errors"),
                  F.countDistinct("source_file", "source_row").alias("keys")).first()
if stats.total != stats.keys:
    raise ValueError("Positions physiques non uniques")

# COMMAND ----------

added = 0
if new_paths:
    fresh = batch.filter(F.regexp_replace("source_file", "^dbfs:", "").isin(new_paths))
    added = fresh.count()
    (delta.alias("t").merge(fresh.withColumn("ingestion_timestamp", F.current_timestamp()).alias("s"),
        "regexp_replace(t.source_file, '^dbfs:', '') = regexp_replace(s.source_file, '^dbfs:', '') "
        "AND t.source_row = s.source_row")
        .whenNotMatchedInsertAll().execute())
    verify(canonical(batch), stored().filter(F.col("source_file").isin(list(incoming))))

# COMMAND ----------

dbutils.notebook.exit(json.dumps({
    "ingest_date": day, "files": len(incoming), "new_files": len(new_paths),
    "rows": stats.total, "inserted_rows": added, "parse_errors": stats.errors,
    "status": "loaded" if new_paths else "replay"
}))
