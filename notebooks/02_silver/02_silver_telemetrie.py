# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver — Lot 2 : Télémétrie des compteurs (Normalisation, Dédoublonnage & Index)
# MAGIC **Propriétaire :** Arthur  
# MAGIC **Source :** `workspace.bronze.telemetrie` (1 390 157 lignes : v1, v2 et rejets JSON)  
# MAGIC **Cibles :**
# MAGIC - `workspace.silver.telemetrie` (une seule mesure normalisée par compteur et par heure UTC)
# MAGIC - `workspace.silver.quarantine_telemetrie_rejets` (410 rejets JSON + éventuelles anomalies techniques)
# MAGIC - `workspace.silver.quarantine_telemetrie_doublons` (doublons horaires isolés avant calcul d'index)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, ArrayType, TimestampType
)

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Lecture Bronze & Routage immédiat des rejets JSON (`parse_status = 'ERROR'`)

# COMMAND ----------

df_bronze = spark.table("workspace.bronze.telemetrie")

# 1.1 Isolation des 410 rejets JSON avant tout parsing
df_rejets_json = (
    df_bronze
    .filter(F.col("parse_status") != "OK")
    .select(
        "source_file",
        "file_sha256",
        "source_row",
        "raw_payload",
        "parse_status",
        "parse_error",
        "firmware_layout",
        "ingestion_timestamp"
    )
    .withColumn("quarantine_reason", F.coalesce(F.col("parse_error"), F.lit("INVALID_JSON")))
    .withColumn("silver_processed_at", F.current_timestamp())
)

# 1.2 Conservation des 1 389 747 lignes lisibles avec décodage UTF-8 du payload binaire
df_ok_raw = (
    df_bronze
    .filter(F.col("parse_status") == "OK")
    .withColumn("payload_str", F.col("raw_payload").cast("string"))
)

print(f"Total lignes Bronze       : {df_bronze.count()}")
print(f"Rejets JSON isolés        : {df_rejets_json.count()} (attendu : 410)")
print(f"Lignes lisibles à traiter : {df_ok_raw.count()} (attendu : 1 389 747)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Parsing & Harmonisation des schémas Firmware v1 et Firmware v2

# COMMAND ----------

# Schéma JSON Firmware v1
schema_v1 = StructType([
    StructField("meterId", StringType(), True),
    StructField("ts", StringType(), True),
    StructField("index_kwh", DoubleType(), True),
    StructField("power_w", DoubleType(), True),
    StructField("status", StringType(), True)
])

# Schéma JSON Firmware v2
schema_v2 = StructType([
    StructField("meter_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("readings", StructType([
        StructField("index_wh", DoubleType(), True),
        StructField("active_power_w", DoubleType(), True),
        StructField("reactive_power_var", DoubleType(), True)
    ]), True),
    StructField("quality", StructType([
        StructField("code", IntegerType(), True),
        StructField("flags", ArrayType(StringType()), True)
    ]), True),
    StructField("fw", StringType(), True)
])

# 2.1 Traitement Firmware v1 (horodatage Europe/Paris -> UTC, index déjà en kWh)
df_v1 = (
    df_ok_raw
    .filter(F.col("firmware_layout") == "v1")
    .withColumn("j", F.from_json(F.col("payload_str"), schema_v1))
    .select(
        F.trim(F.col("j.meterId")).alias("meter_id"),
        # v1 fournit un horodatage local Europe/Paris sans fuseau explicite -> conversion vers UTC
        F.to_utc_timestamp(F.to_timestamp(F.col("j.ts"), "yyyy-MM-dd HH:mm:ss"), "Europe/Paris").alias("ts_utc"),
        F.col("j.index_kwh").cast("double").alias("index_kwh"),
        F.col("j.power_w").cast("double").alias("power_w"),
        F.lit(None).cast("double").alias("reactive_power_var"),
        F.upper(F.trim(F.col("j.status"))).alias("device_status"),
        F.lit(None).cast("int").alias("quality_code"),
        F.lit("1.0").alias("firmware_version"),
        F.lit("v1").alias("firmware_layout"),
        "source_file",
        "file_sha256",
        "source_row",
        "ingestion_timestamp"
    )
)

# 2.2 Traitement Firmware v2 (horodatage ISO UTC 'Z', index_wh -> kWh / 1000)
df_v2 = (
    df_ok_raw
    .filter(F.col("firmware_layout") == "v2")
    .withColumn("j", F.from_json(F.col("payload_str"), schema_v2))
    .select(
        F.trim(F.col("j.meter_id")).alias("meter_id"),
        # v2 fournit un timestamp ISO 8601 en UTC (ex: 2026-01-22T14:00:00Z)
        F.to_timestamp(F.col("j.timestamp")).alias("ts_utc"),
        (F.col("j.readings.index_wh") / F.lit(1000.0)).cast("double").alias("index_kwh"),
        F.col("j.readings.active_power_w").cast("double").alias("power_w"),
        F.col("j.readings.reactive_power_var").cast("double").alias("reactive_power_var"),
        F.when(F.col("j.quality.code") == 0, F.lit("OK")).otherwise(F.lit("ERR")).alias("device_status"),
        F.col("j.quality.code").alias("quality_code"),
        F.col("j.fw").alias("firmware_version"),
        F.lit("v2").alias("firmware_layout"),
        "source_file",
        "file_sha256",
        "source_row",
        "ingestion_timestamp"
    )
)

df_unified = df_v1.unionByName(df_v2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Contrôle PRM (14 caractères) & Normalisation temporelle (UTC / Europe/Paris)

# COMMAND ----------

# Normalisation du PRM : si entier tronqué (1 à 13 chiffres), re-padding à 14 chiffres avec '0'
df_prm_norm = df_unified.withColumn(
    "meter_id_raw", F.col("meter_id")
).withColumn(
    "meter_id",
    F.when(
        F.col("meter_id").isNotNull() & F.col("meter_id").rlike(r"^\d{1,13}$"),
        F.lpad(F.col("meter_id"), 14, "0")
    ).otherwise(F.col("meter_id"))
)

# Contrôle des rejets techniques après parsing (meter_id invalide != 14 chiffres, ts_utc null ou index null)
cond_valide = (
    F.col("meter_id").isNotNull()
    & F.col("meter_id").rlike(r"^\d{14}$")
    & F.col("ts_utc").isNotNull()
    & F.col("index_kwh").isNotNull()
)

df_rejets_tech = (
    df_prm_norm
    .filter(~cond_valide)
    .withColumn(
        "quarantine_reason",
        F.when(~F.col("meter_id").rlike(r"^\d{14}$") | F.col("meter_id").isNull(), F.lit("PRM_INVALIDE"))
        .when(F.col("ts_utc").isNull(), F.lit("TIMESTAMP_INVALIDE"))
        .otherwise(F.lit("INDEX_MANQUANT_SUR_ERR"))
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

df_clean_pre_dedup = (
    df_prm_norm
    .filter(cond_valide)
    # Granularité horaire stricte en UTC (évite l'ambiguïté du changement d'heure d'été)
    .withColumn("hour_utc", F.date_trunc("hour", F.col("ts_utc")))
    # Conversion en heure légale française Europe/Paris pour le métier et les heures creuses
    .withColumn("ts_paris", F.from_utc_timestamp(F.col("hour_utc"), "Europe/Paris"))
    .withColumn("date_locale", F.to_date(F.col("ts_paris")))
    .withColumn("heure_locale", F.hour(F.col("ts_paris")))
    # Règle métier : Heures Creuses de 22h à 6h heure légale française
    .withColumn(
        "periode_tarifaire",
        F.when((F.col("heure_locale") >= 22) | (F.col("heure_locale") < 6), F.lit("HC"))
        .otherwise(F.lit("HP"))
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Dédoublonnage strict par `(meter_id, hour_utc)` AVANT calcul d'index

# COMMAND ----------

# Priorité de conservation en cas de doublon sur la même heure UTC :
# 1. Relevé avec device_status == 'OK' prioritaire sur 'ERR'
# 2. Firmware le plus récent (v2 avant v1)
# 3. Ingestion la plus récente puis ordre déterministe de fichier/ligne
w_dedup = Window.partitionBy("meter_id", "hour_utc").orderBy(
    F.when(F.col("device_status") == "OK", F.lit(0)).otherwise(F.lit(1)).asc(),
    F.col("firmware_layout").desc(),
    F.col("ingestion_timestamp").desc(),
    F.col("source_file").desc(),
    F.col("source_row").desc()
)

df_ranked = df_clean_pre_dedup.withColumn("rn", F.row_number().over(w_dedup))

df_dedup = df_ranked.filter(F.col("rn") == 1).drop("rn")

df_doublons = (
    df_ranked
    .filter(F.col("rn") > 1)
    .drop("rn")
    .withColumn("quarantine_reason", F.lit("DOUBLON_METER_HOUR_UTC"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

print(f"Lignes uniques (meter_id, hour_utc) : {df_dedup.count()}")
print(f"Doublons horaires isolés           : {df_doublons.count()}")
print(f"Rejets techniques post-parsing     : {df_rejets_tech.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Calcul des consommations horaires (écart d'index) & Détection d'anomalies

# COMMAND ----------

w_meter = Window.partitionBy("meter_id").orderBy(F.col("hour_utc").asc())

df_telemetrie_silver = (
    df_dedup
    .withColumn("prev_hour_utc", F.lag("hour_utc").over(w_meter))
    .withColumn("prev_index_kwh", F.lag("index_kwh").over(w_meter))
    .withColumn("prev_status", F.lag("device_status").over(w_meter))
    # Écart temporel en heures entre deux relevés consécutifs du compteur
    .withColumn(
        "gap_hours",
        (F.unix_timestamp("hour_utc") - F.unix_timestamp("prev_hour_utc")) / F.lit(3600.0)
    )
    # Différence brute d'index
    .withColumn("raw_delta_kwh", F.col("index_kwh") - F.col("prev_index_kwh"))
    # Flags d'anomalies :
    # - is_gap : rupture de séquence (trou > 1 heure entre deux relevés)
    # - is_reset : remise à zéro ou remplacement compteur (index actuel < index précédent)
    # - is_device_err : relevé signalé en erreur par le compteur
    .withColumn("is_gap", F.col("gap_hours").isNotNull() & (F.col("gap_hours") > 1.0))
    .withColumn("is_reset", F.col("raw_delta_kwh").isNotNull() & (F.col("raw_delta_kwh") < 0.0))
    .withColumn("is_device_err", F.col("device_status") != "OK")
    # Consommation horaire validée (NULL si 1er relevé, rupture > 1h ou reset d'index)
    .withColumn(
        "conso_kwh",
        F.when(
            F.col("prev_index_kwh").isNull() | F.col("is_gap") | F.col("is_reset"),
            F.lit(None).cast("double")
        ).otherwise(F.round(F.col("raw_delta_kwh"), 6))
    )
    .withColumn("silver_processed_at", F.current_timestamp())
    .drop("prev_hour_utc", "prev_index_kwh", "prev_status")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Écriture idempotente des tables Silver & Quarantaine

# COMMAND ----------

(
    df_telemetrie_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.telemetrie")
)

(
    df_rejets_json.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.quarantine_telemetrie_rejets")
)

if df_rejets_tech.count() > 0:
    (
        df_rejets_tech.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("workspace.silver.quarantine_telemetrie_rejets_tech")
    )

(
    df_doublons.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.quarantine_telemetrie_doublons")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Contrôles qualité bloquants (Validation Jalon S3)

# COMMAND ----------

df_check = spark.table("workspace.silver.telemetrie")

nb_total_silver = df_check.count()
nb_couples_distincts = df_check.select("meter_id", "hour_utc").distinct().count()
nb_rejets_q = spark.table("workspace.silver.quarantine_telemetrie_rejets").count()
nb_doublons_q = spark.table("workspace.silver.quarantine_telemetrie_doublons").count()
nb_rejets_tech_q = df_rejets_tech.count()
nb_prm_repares = df_check.filter(F.length(F.col("meter_id_raw")) < 14).count()

nb_resets = df_check.filter(F.col("is_reset") == True).count()
nb_gaps = df_check.filter(F.col("is_gap") == True).count()
nb_err = df_check.filter(F.col("is_device_err") == True).count()

print("=== BILAN CONTRÔLES SILVER TÉLÉMÉTRIE ===")
print(f"Lignes retenues (Silver)           : {nb_total_silver}")
print(f"Couples (meter_id, hour_utc)       : {nb_couples_distincts}")
print(f"Dont PRM <14 chiffres réparés      : {nb_prm_repares}")
print(f"Rejets JSON isolés (quarantaine)   : {nb_rejets_q} (attendu : 410)")
print(f"Rejets techniques (index manquant) : {nb_rejets_tech_q} (attendu : 951)")
print(f"Doublons horaires isolés           : {nb_doublons_q}")
print(f"Conservation des volumes           : {nb_total_silver + nb_rejets_q + nb_doublons_q + nb_rejets_tech_q} (attendu : 1 390 157)")
print(f"Anomalies signalées — Resets (<0)  : {nb_resets}")
print(f"Anomalies signalées — Ruptures >1h : {nb_gaps}")
print(f"Anomalies signalées — Statut ERR   : {nb_err}")

assert nb_total_silver == nb_couples_distincts, "Erreur : doublons (meter_id, hour_utc) encore présents dans Silver !"
assert nb_rejets_q == 410, f"Erreur : {nb_rejets_q} rejets JSON au lieu de 410"
assert nb_rejets_tech_q == 951, f"Erreur : {nb_rejets_tech_q} rejets techniques au lieu de 951"
assert (nb_total_silver + nb_rejets_q + nb_doublons_q + nb_rejets_tech_q) == 1390157, "Erreur : perte ou création de lignes !"

print("VALIDATION SILVER TÉLÉMÉTRIE OK - Rejeu stable, unicité horaire et anomalies tracées.")
