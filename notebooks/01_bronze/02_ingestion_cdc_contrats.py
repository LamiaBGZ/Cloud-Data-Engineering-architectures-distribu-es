# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Ingestion Bronze du journal CDC des contrats
# MAGIC Lot initial complet et immuable. Exécuter un seul chargement à la fois.

# COMMAND ----------

from collections import Counter
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import re

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

dbutils.widgets.text("target_catalog", "workspace", "Catalogue cible")
dbutils.widgets.text("source_directory", "/Volumes/workspace/raw/voltanord_sources/cdc_contrats/", "Dossier CDC")
catalog = dbutils.widgets.get("target_catalog").strip()
directory = Path(dbutils.widgets.get("source_directory").strip())
if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", catalog):
    raise ValueError("Catalogue invalide.")
if directory.parts[:2] != ("/", "Volumes") or len(directory.parts) < 6 or ".." in directory.parts:
    raise ValueError("Utiliser /Volumes/catalogue/schema/volume/dossier.")
namespace = f"`{catalog}`.`bronze`"
target = f"{namespace}.`cdc_contracts`"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schéma et lecture stricte du JSON
# MAGIC Une ligne invalide reste dans le lot avec son texte et un code d'erreur.

# COMMAND ----------

SOURCE = StructType([
    StructField("db", StringType()),
    StructField("schema", StringType()),
    StructField("table", StringType()),
    StructField("lsn", LongType()),
    StructField("txId", LongType()),
])
CONTRACT = StructType([
    StructField("contract_id", StringType()),
    StructField("customer_id", LongType()),
    StructField("site_id", LongType()),
    StructField("tariff_option", StringType()),
    StructField("subscribed_kva", IntegerType()),
    StructField("start_date", IntegerType()),
    StructField("end_date", IntegerType()),
    StructField("status", StringType()),
])
EVENT = StructType([
    StructField("op", StringType()),
    StructField("ts_ms", LongType()),
    StructField("source", SOURCE),
    StructField("before", CONTRACT),
    StructField("after", CONTRACT),
])
SCHEMA = StructType([
    StructField("source_file", StringType()),
    StructField("source_line", LongType()),
    StructField("source_file_date", DateType()),
    StructField("file_sha256", StringType()),
    StructField("raw_payload", StringType()),
    *EVENT.fields,
    StructField("parse_status", StringType()),
    StructField("parse_error", StringType()),
])


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate_key")
    return obj


def typed_value(value, field):
    dtype = field.dataType
    if value is None and field.name in ("before", "after", "end_date"):
        return None
    if isinstance(dtype, StructType):
        if not isinstance(value, dict) or set(value) != set(dtype.fieldNames()):
            raise ValueError("schema")
        return tuple(typed_value(value[f.name], f) for f in dtype)
    if isinstance(dtype, StringType) and isinstance(value, str):
        value.encode("utf-8")
        return value
    if isinstance(dtype, (IntegerType, LongType)) and type(value) is int:
        limit = 2 ** (31 if isinstance(dtype, IntegerType) else 63)
        if -limit <= value < limit:
            return value
    raise ValueError("type")


def parse_event(raw):
    try:
        obj = json.loads(raw, object_pairs_hook=unique_keys)
        values = typed_value(obj, StructField("event", EVENT))
        return (*values, "OK", None)
    except json.JSONDecodeError:
        code = "INVALID_JSON"
    except (ValueError, RecursionError):
        code = "INVALID_STRUCTURE"
    return (*(None for _ in EVENT), "ERROR", code)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inventaire et numérotation physique avant distribution

# COMMAND ----------

def load_batch(folder):
    files = sorted(folder.glob("*.jsonl"))
    if len(files) != 86:
        raise ValueError(f"86 fichiers attendus, {len(files)} trouvés.")
    rows = []
    for path in files:
        if not re.fullmatch(r"cdc_contracts_[0-9]{8}\.jsonl", path.name):
            raise ValueError("Nom de fichier CDC inattendu.")
        day = datetime.strptime(path.stem[-8:], "%Y%m%d").date()
        data = path.read_bytes()
        if not data:
            raise ValueError("Fichier CDC vide.")
        digest = sha256(data).hexdigest()
        # LF ou CRLF. Un dernier LF termine la ligne, sans en créer une autre.
        lines = data.decode("utf-8").removesuffix("\n").split("\n")
        for number, line in enumerate(lines, 1):
            raw = line.removesuffix("\r")
            rows.append((str(path), number, day, digest, raw, *parse_event(raw)))
    return rows


rows = load_batch(directory)
expected = Counter(rows)
if len({row[:2] for row in rows}) != len(rows):
    raise ValueError("Clé physique dupliquée.")
print(f"Fichiers : 86 | Occurrences : {len(rows)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Contrôle de la cible et écriture Delta du lot complet

# COMMAND ----------

def read_content():
    if spark.sql(f"DESCRIBE DETAIL {target}").select("format").first()[0] != "delta":
        raise ValueError("La cible doit être une table Delta.")
    frame = spark.table(target)
    if frame.schema.simpleString() != StructType([
        *SCHEMA.fields, StructField("ingestion_timestamp", TimestampType())
    ]).simpleString():
        raise ValueError("Schéma cible incompatible.")
    # Les Row Spark imbriqués sont des tuples. Conserver les multiplicités.
    result = frame.limit(len(rows) + 1).collect()
    if any(row[-1] is None for row in result):
        raise ValueError("Horodatage d'ingestion absent.")
    return Counter(tuple(row[:-1]) for row in result)


spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")
current = read_content() if spark.catalog.tableExists(target) else Counter()
if current:
    if current != expected:
        raise ValueError("Lot différent de la cible existante. Aucune écriture.")
    print("Rejeu identique vérifié, aucune écriture.")
else:
    batch = spark.createDataFrame(rows, SCHEMA).withColumn("ingestion_timestamp", F.current_timestamp())
    batch.write.format("delta").mode("append").saveAsTable(target)
    current = read_content()
    if current != expected:
        raise RuntimeError("Écart de contenu après écriture Delta.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bilan agrégé du lot audité
# MAGIC Un écart est signalé après conservation des lignes en Bronze.

# COMMAND ----------

def metrics(content):
    records = [dict(zip(SCHEMA.fieldNames(), row)) for row in content.elements()]
    valid = [r for r in records if r["parse_status"] == "OK"]
    events = {tuple(r[k] for k in EVENT.fieldNames()) for r in valid}
    return {
        "fichiers": len({r["source_file"] for r in records}),
        "occurrences": len(records),
        "erreurs": len(records) - len(valid),
        "supplémentaires": len(valid) - len(events),
        "LSN distincts": len({r["source"][3] for r in valid}),
        "before": sum(r["before"] is not None for r in valid),
        "after": sum(r["after"] is not None for r in valid),
        **{op: sum(r["op"] == op for r in valid) for op in ("c", "u", "d")},
    }


baseline = {
    "fichiers": 86, "occurrences": 162, "erreurs": 0, "supplémentaires": 5,
    "LSN distincts": 157, "before": 94, "after": 157, "c": 68, "u": 89, "d": 5,
}
observed = metrics(current)
print(observed)
if observed != baseline:
    raise RuntimeError("Lot conservé en Bronze, écarts avec les statistiques de référence.")
