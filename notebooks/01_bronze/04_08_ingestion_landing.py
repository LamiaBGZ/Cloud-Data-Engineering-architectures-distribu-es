# Databricks notebook source
# MAGIC %md
# MAGIC # 04 à 08 — Fichiers du lot initial VoltaNord
# MAGIC Exécution séquentielle. Préparer les répertoires ou déposer l'archive du lot.

# COMMAND ----------

import csv
import gzip
import json
import zipfile
import xml.etree.ElementTree as ET
from hashlib import sha256
from pathlib import Path
from pyspark.sql import functions as F, types as T

dbutils.widgets.text("landing_root", "/Volumes/workspace/raw/voltanord_sources/")
root = Path(dbutils.widgets.get("landing_root"))
if root != Path("/Volumes/workspace/raw/voltanord_sources"):
    raise ValueError("Vérifier le volume du lot VoltaNord.")
limits = {
    "meteo": (4, 1440, 0), "paiements": (5, 1850, 0),
    "factures": (4, 1895, 0), "crm_tickets": (2, 324, 0),
    "telemetrie": (250, 1390157, 410),
}
archive = root / "voltanord_04_08.zip"
if archive.is_file():
    if sha256(archive.read_bytes()).hexdigest() != "11d7c5aaf3242b4fe886a59d311ead31c06f87d07e7264190d70aa70376dcab4":
        raise ValueError("Empreinte de l'archive différente du lot validé.")
    with zipfile.ZipFile(archive) as bundle:
        for member in bundle.namelist():
            dest = root / member
            if not dest.is_relative_to(root) or ".." in dest.parts or member.split("/")[0] not in limits:
                raise ValueError("Chemin d'archive inattendu.")
            original = bundle.read(member)
            if dest.exists():
                if dest.read_bytes() != original:
                    raise ValueError("Conflit de fichier source.")
            else:
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(original)
                if dest.read_bytes() != original:
                    raise IOError("Échec du contrôle de copie.")
    print("Fichiers sources vérifiés", len(bundle.namelist()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conservation des occurrences et contrôle des écritures

# COMMAND ----------

def ingest_landing(name, frame):
    if name not in limits:
        raise ValueError("Cible inconnue.")
    table = "workspace.bronze." + name
    populated = spark.catalog.tableExists(table)
    if populated:
        if spark.sql("DESCRIBE DETAIL " + table).select("format").first()[0] != "delta":
            raise ValueError("Format incompatible.")
        populated = bool(spark.table(table).take(1))
    if not populated:
        (frame.withColumn("ingestion_timestamp", F.current_timestamp())
         .write.format("delta").mode("append").saveAsTable(table))
    actual = spark.table(table)
    payload = actual.drop("ingestion_timestamp")
    if frame.schema.simpleString() != payload.schema.simpleString():
        raise ValueError(name + " : schéma différent.")
    # Une égalité de cardinalité et une différence multiensemble vide suffisent.
    stats = actual.agg(
        F.countDistinct("source_file"), F.count("*"),
        F.sum((F.col("parse_status") == "ERROR").cast("long")),
        F.countDistinct("source_file", "source_row"), F.count("ingestion_timestamp"),
    ).first()
    print(name, "fichiers, lignes, rejets, clés physiques, horodatages", tuple(stats),
          "rejeu" if populated else "chargement")
    if stats[1] != frame.count() or frame.exceptAll(payload).limit(1).count():
        raise ValueError(name + " : divergence de contenu.")
    if tuple(stats[:3]) != limits[name] or stats[3] != stats[1] or stats[4] != stats[1]:
        raise ValueError(name + " : écart au lot de référence.")
    print(name, "contenu vérifié")


def source_paths(name, pattern):
    files = sorted((root / name).glob(pattern))
    if len(files) != limits[name][0]:
        raise ValueError(name + " : inventaire incorrect.")
    return files


def small_frame(name, pattern, columns, parser):
    rows = []
    for path in source_paths(name, pattern):
        data = path.read_bytes()
        digest = sha256(data).hexdigest()
        for number, raw, values, error in parser(data):
            rows.append((str(path), number, digest, raw, "ERROR" if error else "OK",
                         error, *(values if values is not None else [None] * len(columns))))
    schema = ("source_file string, source_row long, file_sha256 string, raw_payload binary, "
              "parse_status string, parse_error string, " + ", ".join(c + " string" for c in columns))
    return spark.createDataFrame(rows, schema)


def csv_records(data, columns, weather):
    encoding, sep = ("cp1252", ";") if weather else ("utf-8", ",")
    def parse(line):
        return next(csv.reader([line.decode(encoding)], delimiter=sep, strict=True))
    lines = data.splitlines(keepends=True)
    header = parse(lines[0])
    if weather and header[-1] == "":
        header[-1] = "trailing_field"
    allowed = [columns, [c for c in columns if c != "INSOLH"]] if weather else [columns]
    if not any(sorted(header) == sorted(h) for h in allowed):
        raise ValueError("En-tête CSV incompatible.")
    for i, line in enumerate(lines[1:], 2):
        try:
            values = parse(line)
            if len(values) != len(header):
                raise ValueError()
            record = dict(zip(header, values))
            yield i, line, [record.get(c) for c in columns], None
        except (csv.Error, ValueError):
            yield i, line, None, "CSV_OR_ENCODING"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 04 — Météo, deux dispositions de colonnes

# COMMAND ----------

weather_cols = "NUM_POSTE NOM_USUEL LAT LON ALTI AAAAMMJJ RR TN TX TM FFM INSOLH trailing_field".split()
ingest_landing("meteo", small_frame("meteo", "*.csv", weather_cols,
                                    lambda data: csv_records(data, weather_cols, True)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 05 — Paiements de février à juin

# COMMAND ----------

payment_cols = "reference facture date_operation montant moyen statut libelle".split()
ingest_landing("paiements", small_frame("paiements", "*.csv", payment_cols,
                                        lambda data: csv_records(data, payment_cols, False)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 06 — Factures et lignes imbriquées

# COMMAND ----------

invoice_cols = ("invoice_id contract_id customer period tariff_option lines total_ht vat "
                "total_ttc currency issued_at due_date").split()


def invoices(data):
    try:
        records = json.loads(data)
        if not isinstance(records, list):
            raise ValueError()
    except ValueError:
        yield 1, data, None, "INVALID_DOCUMENT"
        return
    for i, obj in enumerate(records, 1):
        raw = json.dumps(obj, ensure_ascii=False).encode()
        if not isinstance(obj, dict) or not isinstance(obj.get("lines"), list):
            yield i, raw, None, "INVALID_INVOICE"
            continue
        def as_text(v):
            return v if v is None or isinstance(v, str) else json.dumps(v, ensure_ascii=False)
        yield i, raw, [as_text(obj.get(c)) for c in invoice_cols], None


ingest_landing("factures", small_frame("factures", "*.json", invoice_cols, invoices))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 07 — Tickets CRM v1 et v2

# COMMAND ----------

ticket_cols = "xml_namespace customerRef customer createdAt category channel subject body events".split()


def tickets(data):
    try:
        doc = ET.fromstring(data)
    except ET.ParseError:
        yield 1, data, None, "INVALID_XML"
        return
    namespace = doc.tag.split("}")[0].lstrip("{")
    for i, ticket in enumerate(doc, 1):
        raw = ET.tostring(ticket, encoding="utf-8")
        if ticket.tag != "{" + namespace + "}ticket":
            yield i, raw, None, "INVALID_ELEMENT"
            continue
        values = [namespace]
        for c in ticket_cols[1:]:
            element = ticket.find("{" + namespace + "}" + c)
            if element is None:
                values.append(None)
            elif c in ("events", "customer"):
                values.append(ET.tostring(element, encoding="unicode"))
            else:
                values.append(element.text)
        yield i, raw, values, None


ingest_landing("crm_tickets", small_frame("crm_tickets", "*.xml", ticket_cols, tickets))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 08 — Télémétrie gzip distribuée par fichier

# COMMAND ----------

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
    return decoded


source_paths("telemetrie", "ingest_date=*/*.jsonl.gz")
decode_gzip = F.udf(unpack, "array<struct<source_row:bigint,raw_payload:binary,parse_status:string,parse_error:string,firmware_layout:string>>")
files = (spark.read.format("binaryFile").option("recursiveFileLookup", "true")
         .option("pathGlobFilter", "*.jsonl.gz").load(str(root / "telemetrie")))
measurements = (files.select(F.col("path").alias("source_file"), F.sha2("content", 256).alias("file_sha256"),
                             F.explode(decode_gzip("content")).alias("record"))
                .select("source_file", "file_sha256", "record.*"))
ingest_landing("telemetrie", measurements)
