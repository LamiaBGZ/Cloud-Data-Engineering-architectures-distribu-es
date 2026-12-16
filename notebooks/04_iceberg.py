# Databricks notebook source
# MAGIC %md
# MAGIC # S4 · VoltaNord — Delta, Iceberg managé et UniForm
# MAGIC Exécuter dans un schéma perf réservé aux tests. Aucun remplacement de table existante.

# COMMAND ----------

import time
import uuid
from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")
P = "workspace.perf"
S = "workspace.silver.telemetrie"
run = uuid.uuid4().hex[:12]
def sql(q):
    return spark.sql(q).collect()

version = sql(f"DESCRIBE HISTORY {S} LIMIT 1")[0]["version"]
silver = spark.read.option("versionAsOf", version).table(S)
source = (silver.select("meter_id","ts_utc","index_kwh","power_w")
          .withColumn("copie", F.explode(F.sequence(F.lit(1), F.lit(5))))
          .withColumn("meter_id", F.concat("meter_id", F.lit("-"), F.col("copie")))
          .drop("copie"))
source.createOrReplaceTempView("source_perf")
day = "ts_utc >= '2026-03-05' AND ts_utc < '2026-03-06'"
aug = "ts_utc >= '2026-08-02' AND ts_utc < '2026-08-03'"
n, nd, na, key = sql(f"""SELECT count(*), count_if({day}), count_if({aug}), min(meter_id)
                          FROM source_perf""")[0]
assert n == 1368170 * 5 and nd and not na and key.replace("-", "").isdigit()
print("S4 SOURCE", run, version, n, nd)
sql(f"CREATE SCHEMA IF NOT EXISTS {P}")
sql(f"CREATE VOLUME IF NOT EXISTS {P}.iceberg")

# COMMAND ----------

dbutils.widgets.dropdown("mode_s4", "complet", ["complet", "iceberg"])
formats = ["delta", "iceberg", "uniform"] if dbutils.widgets.get("mode_s4") == "complet" else ["iceberg"]
ice_props = """TBLPROPERTIES ('delta.enableDeletionVectors'='false',
'delta.enableRowTracking'='false')"""
props = """TBLPROPERTIES ('delta.enableDeletionVectors'='false',
'delta.columnMapping.mode'='name','delta.enableIcebergCompatV2'='true',
'delta.universalFormat.enabledFormats'='iceberg')"""
ops = {
    "compteur": f"SELECT sum(index_kwh) FROM {{t}} WHERE meter_id='{key}'",
    "jour": f"SELECT count(*), avg(power_w) FROM {{t}} WHERE {day}",
    "global": "SELECT max(index_kwh)-min(index_kwh) FROM {t}",
    "insert": f"INSERT INTO {{t}} SELECT meter_id, ts_utc + INTERVAL 150 DAYS, index_kwh, power_w FROM {{t}} WHERE {day}",
    "merge": f"""MERGE INTO {{t}} AS s USING (SELECT * FROM {{t}} WHERE {day}) AS m
                 ON s.meter_id=m.meter_id AND s.ts_utc=m.ts_utc
                 WHEN MATCHED THEN UPDATE SET s.power_w=m.power_w""",
    "delete": f"DELETE FROM {{t}} WHERE {aug}",
}
def diagnostic(e):
    return str(e).split("JVM stacktrace")[0].split("== SQL")[0][:900]

def measure(fmt, op, trial, query, table):
    start = time.perf_counter()
    result = sql(query)
    elapsed = round(time.perf_counter() - start, 4)
    print("S4 TIME", fmt, op, trial, elapsed)
    return (run, version, fmt, op, trial, elapsed, table)

def save(rows):
    if rows:
        (spark.createDataFrame(rows, "run_id STRING, silver_version LONG, format STRING, operation STRING, essai INT, secondes DOUBLE, cible STRING")
         .withColumn("mesure_le", F.current_timestamp())
         .write.format("delta").mode("append").saveAsTable(P + ".mesures"))

# COMMAND ----------

# Trois créations distinctes par format, rotation de l'ordre des formats.
# Les essais 2 et 3 sont conservés dans perf pour éviter tout DROP.
targets = {}
for fmt in formats:
    base = P + ".tele_" + fmt
    targets[fmt] = base if not spark.catalog.tableExists(base) else base + "_" + run
print("S4 CIBLES", targets)
failed = set()
for i in range(1, 4):
    results = []
    for fmt in formats[i-1:] + formats[:i-1]:
        t = targets[fmt] if i == 1 else targets[fmt] + "_" + run + "_" + str(i)
        provider = "ICEBERG" if fmt == "iceberg" else "DELTA"
        try:
            row = measure(fmt, "ctas", i, f"""CREATE TABLE {t} USING {provider}
                CLUSTER BY (meter_id, ts_utc) {props if fmt == 'uniform' else ice_props if fmt == 'iceberg' else ''}
                AS SELECT * FROM source_perf""", t)
            assert sql(f"SELECT count(*) FROM {t}")[0][0] == n
            results.append(row)
        except Exception as exc:
            print("S4 REFUS", fmt, i, diagnostic(exc))
            if i == 1:
                failed.add(fmt)
    save(results)
assert set(formats) - failed and "delta" not in failed

# COMMAND ----------

for i in range(1, 4):
    results = []
    for fmt in (["delta","iceberg"] if i != 2 else ["iceberg","delta"]):
        if fmt in failed or fmt not in targets:
            continue
        t = targets[fmt]
        for op, query in ops.items():
            try:
                row = measure(fmt, op, i, query.format(t=t), t)
                if op in ("insert", "delete"):
                    assert sql(f"SELECT count(*) FROM {t} WHERE {aug}")[0][0] == (nd if op == "insert" else 0)
                results.append(row)
            except Exception as exc:
                print("S4 REFUS", fmt, op, i, diagnostic(exc))
                if op in ("insert", "delete"):
                    save(results)
                    raise
        assert sql(f"SELECT count(*) FROM {t}")[0][0] == n
    save(results)

# COMMAND ----------

for r in sql(f"""SELECT format, operation, count(*), round(percentile(secondes, 0.5), 4)
                FROM {P}.mesures WHERE run_id='{run}' GROUP BY format, operation ORDER BY format, operation"""):
    print("S4 MED", *r)
for fmt, t in targets.items():
    if fmt in failed:
        continue
    for cmd in ["DESCRIBE DETAIL","DESCRIBE EXTENDED","DESCRIBE HISTORY","SHOW TBLPROPERTIES"]:
        try:
            rows = sql(cmd + " " + t)
            if cmd == "DESCRIBE DETAIL":
                r = rows[0].asDict()
                data = [r.get(k) for k in ("format","numFiles","sizeInBytes","clusteringColumns")]
            elif cmd == "DESCRIBE EXTENDED":
                data = [(r[0],r[1]) for r in rows if r[0] in ("Provider","Statistics","Type")]
            elif cmd == "DESCRIBE HISTORY":
                data = len(rows)
            else:
                data = [(r[0],r[1]) for r in rows if not r[0].endswith(".path")
                        and r[0].startswith(("delta.enable","delta.columnMapping.mode","delta.universal","write.","format-version"))]
            print("S4 META", fmt, cmd, data)
        except Exception as exc:
            print("S4 META", fmt, cmd, diagnostic(exc))
print("S4 FIN", run)
