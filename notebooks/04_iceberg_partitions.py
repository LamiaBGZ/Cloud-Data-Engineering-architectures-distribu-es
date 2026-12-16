# Databricks notebook source
# MAGIC %md
# MAGIC # S4 · Étape 6 — Partitionnement caché et snapshots
# MAGIC Catalogue SQLite éphémère. Entrepôt distinct à chaque exécution.

# COMMAND ----------

# MAGIC %pip install -q "pyiceberg[sql-sqlite,pyarrow,pyiceberg-core]"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import uuid
import json
from pathlib import Path
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.transforms import MonthTransform, DayTransform
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
schema = pa.schema([("meter_id", pa.string()), ("ts_utc", pa.timestamp("us")),
                    ("index_kwh", pa.float64()), ("power_w", pa.float64())])
src = "workspace.silver.telemetrie"
v = spark.sql(f"DESCRIBE HISTORY {src} LIMIT 1").select("version").first()[0]
base = spark.read.option("versionAsOf", v).table(src).where(F.col("meter_id").endswith("7"))
def arrow(start, end):
    pdf = (base.filter((F.col("ts_utc") >= start) & (F.col("ts_utc") < end))
           .select(*schema.names).toPandas())
    return pa.Table.from_pandas(pdf, schema=schema, preserve_index=False)

first = arrow("2026-01-01","2026-03-01")
second = arrow("2026-03-01","2026-05-01")
print("S4 PY source", v, len(first), len(second))

# COMMAND ----------

def experiment(folder):
    uid = uuid.uuid4().hex[:12]
    wh = Path(folder) / uid
    wh.mkdir(parents=True)
    cat = SqlCatalog("local", uri=f"sqlite:////tmp/vn_{uid}.db", warehouse=wh.as_uri())
    cat.create_namespace("vn")
    tbl = cat.create_table("vn.tele", schema=schema)
    with tbl.update_spec() as u:
        u.add_field("ts_utc", MonthTransform(), "mois")
    tbl.append(first)
    snap = tbl.current_snapshot().snapshot_id
    original = set(tbl.inspect.files()["file_path"].to_pylist())
    def plan(start, end):
        tasks = list(tbl.scan(row_filter=f"ts_utc >= '{start}T00:00:00' and ts_utc < '{end}T00:00:00'").plan_files())
        return len(tasks), sum(t.file.record_count for t in tasks)
    print("S4 PY avant", len(original), plan("2026-01-15","2026-01-16"))
    with tbl.update_spec() as u:
        u.remove_field("mois")
        u.add_field("ts_utc", DayTransform(), "jour")
    tbl.append(second)
    files = tbl.inspect.files()
    assert original.issubset(set(files["file_path"].to_pylist()))
    groups = files.select(["spec_id","record_count"]).to_pandas().groupby("spec_id").record_count.agg(["size","sum"])
    print("S4 PY specs", groups.to_dict("index"))
    print("S4 PY scans", plan("2026-01-15","2026-01-16"), plan("2026-03-15","2026-03-16"))
    counts = (tbl.scan(snapshot_id=snap).to_arrow().num_rows, tbl.scan().to_arrow().num_rows)
    assert counts == (len(first), len(first)+len(second))
    meta = Path(tbl.metadata_location.removeprefix("file://"))
    specs = json.loads(meta.read_text())["partition-specs"]
    print("S4 PY metadata", [s["spec-id"] for s in specs], len(list(meta.parent.glob("*.metadata.json"))),
          len(list(meta.parent.glob("snap-*.avro"))), len(list(meta.parent.glob("*-m*.avro"))))
    print("S4 PY FIN", wh, counts, [x.snapshot_id for x in tbl.snapshots()])

try:
    experiment("/Volumes/workspace/perf/iceberg/entrepot")
except OSError as exc:
    print("S4 PY volume", type(exc).__name__)
    experiment("/tmp/iceberg_wh")
