# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver — Lot 4 : Référentiels Géographiques & Données Météorologiques (Anomalie Q-09)
# MAGIC **Propriétaire :** Arthur  
# MAGIC **Sources :** `workspace.bronze.{ref_departements_regions, ref_stations_meteo, meteo}`  
# MAGIC **Cibles :**
# MAGIC - `workspace.silver.ref_departements_regions`
# MAGIC - `workspace.silver.ref_stations_meteo`
# MAGIC - `workspace.silver.meteo` (+ `quarantine_meteo_rejets` si rejets techniques)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")

def parse_double_clean(col_expr):
    c = F.regexp_replace(F.trim(col_expr), ",", ".")
    return F.when(
        c.isNotNull() & c.rlike(r"^[+-]?(\d+(\.\d*)?|\.\d+)$"),
        c.cast("double")
    ).otherwise(F.lit(None).cast("double"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Référentiel Départements & Régions (`ref_departements_regions`)

# COMMAND ----------

df_dept_raw = spark.table("workspace.bronze.ref_departements_regions")

w_dept = Window.partitionBy("code_dept_norm").orderBy(F.col("ingestion_timestamp").desc(), F.col("source_line").desc())

df_dept_silver = (
    df_dept_raw
    .filter((F.col("parse_status") == "OK") & F.col("code_departement").isNotNull())
    .withColumn("dept_trim", F.upper(F.trim(F.col("code_departement"))))
    # Padding sur 2 caractères pour départements numériques 1..9 (ex: '1' -> '01'), intact pour 2A/2B/971...
    .withColumn(
        "code_dept_norm",
        F.when(F.col("dept_trim").rlike(r"^\d{1,2}$"), F.lpad(F.col("dept_trim"), 2, "0"))
         .otherwise(F.col("dept_trim"))
    )
    .withColumn("rn", F.row_number().over(w_dept))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .select(
        F.col("code_dept_norm").alias("code_departement"),
        F.trim(F.col("code_region")).alias("code_region"),
        F.trim(F.col("nom_region")).alias("nom_region"),
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Référentiel Stations Météo (`ref_stations_meteo`)

# COMMAND ----------

df_stations_raw = spark.table("workspace.bronze.ref_stations_meteo")

w_station = Window.partitionBy("num_poste_norm").orderBy(F.col("ingestion_timestamp").desc(), F.col("source_line").desc())

df_regions_distinct = df_dept_silver.select("code_region", "nom_region").distinct()

df_stations_silver = (
    df_stations_raw
    .filter((F.col("parse_status") == "OK") & F.col("num_poste").isNotNull())
    .withColumn("num_poste_norm", F.trim(F.col("num_poste")))
    .withColumn("rn", F.row_number().over(w_station))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .join(df_regions_distinct, F.trim(df_stations_raw["code_region"]) == df_regions_distinct["code_region"], "left")
    .select(
        F.col("num_poste_norm").alias("num_poste"),
        F.upper(F.trim(F.col("nom_usuel"))).alias("nom_usuel"),
        F.trim(df_stations_raw["code_region"]).alias("code_region"),
        F.col("nom_region"),
        parse_double_clean(F.col("lat")).alias("lat"),
        parse_double_clean(F.col("lon")).alias("lon"),
        "source_file",
        "ingestion_timestamp"
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Relevés Météorologiques Quotidiens (`meteo` — Anomalie Q-09)

# COMMAND ----------

df_meteo_raw = spark.table("workspace.bronze.meteo")

# 3.1 Rejets techniques éventuels (parse_status != OK ou clé station/date invalide)
df_meteo_typed = (
    df_meteo_raw
    .withColumn("num_poste_clean", F.trim(F.col("NUM_POSTE")))
    .withColumn("date_releve", F.try_to_date(F.trim(F.col("AAAAMMJJ")), F.lit("yyyyMMdd")))
)

cond_meteo_valide = (
    (F.col("parse_status") == "OK")
    & F.col("num_poste_clean").isNotNull()
    & (F.col("num_poste_clean") != "")
    & F.col("date_releve").isNotNull()
)

df_meteo_rejets = (
    df_meteo_typed
    .filter(~cond_meteo_valide)
    .withColumn("quarantine_reason", F.coalesce(F.col("parse_error"), F.lit("POSTE_OU_DATE_INVALIDE")))
    .withColumn("silver_processed_at", F.current_timestamp())
)

# 3.2 Dédoublonnage strict sur (num_poste, date_releve) et typage sans imputation par 0
w_meteo = Window.partitionBy("num_poste_clean", "date_releve").orderBy(
    F.col("ingestion_timestamp").desc(), F.col("source_row").desc()
)

df_meteo_silver = (
    df_meteo_typed
    .filter(cond_meteo_valide)
    .withColumn("rn", F.row_number().over(w_meteo))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .select(
        F.col("num_poste_clean").alias("num_poste"),
        F.upper(F.trim(F.col("NOM_USUEL"))).alias("nom_usuel"),
        F.col("date_releve"),
        F.year(F.col("date_releve")).alias("annee"),
        F.month(F.col("date_releve")).alias("mois"),
        parse_double_clean(F.col("LAT")).alias("lat"),
        parse_double_clean(F.col("LON")).alias("lon"),
        parse_double_clean(F.col("ALTI")).alias("alti_m"),
        # Conservation stricte des NULL (jamais d'imputation par 0)
        parse_double_clean(F.col("RR")).alias("rr_mm"),
        parse_double_clean(F.col("TN")).alias("tn_c"),
        parse_double_clean(F.col("TX")).alias("tx_c"),
        parse_double_clean(F.col("TM")).alias("tm_c"),
        parse_double_clean(F.col("FFM")).alias("ffm_ms"),
        parse_double_clean(F.col("INSOLH")).alias("insolh_h"),
        "source_file",
        "source_row",
        "ingestion_timestamp"
    )
    # Distinction explicite Q-09 :
    # - has_insolh_schema : INSOLH n'est publié dans le schéma source qu'à partir de mars 2026 (mois >= 3)
    # - is_incomplete_record : au moins une des 5 mesures de base (RR, TN, TX, TM, FFM) manquante,
    #   OU INSOLH manquant sur la période où la colonne est attendue (mois >= 3)
    .withColumn("has_insolh_schema", F.col("mois") >= 3)
    .withColumn(
        "is_incomplete_record",
        F.col("rr_mm").isNull()
        | F.col("tn_c").isNull()
        | F.col("tx_c").isNull()
        | F.col("tm_c").isNull()
        | F.col("ffm_ms").isNull()
        | (F.col("has_insolh_schema") & F.col("insolh_h").isNull())
    )
    .withColumn("silver_processed_at", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Écriture idempotente des tables Silver & Quarantaine

# COMMAND ----------

(
    df_dept_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.ref_departements_regions")
)

(
    df_stations_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.ref_stations_meteo")
)

(
    df_meteo_silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.meteo")
)

if df_meteo_rejets.count() > 0:
    (
        df_meteo_rejets.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable("workspace.silver.quarantine_meteo_rejets")
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Contrôles qualité bloquants (Lot 4)

# COMMAND ----------

nb_dept = spark.table("workspace.silver.ref_departements_regions").count()
nb_stations = spark.table("workspace.silver.ref_stations_meteo").count()
df_meteo_check = spark.table("workspace.silver.meteo")

nb_meteo = df_meteo_check.count()
nb_meteo_distinct = df_meteo_check.select("num_poste", "date_releve").distinct().count()
nb_jan_fev = df_meteo_check.filter(~F.col("has_insolh_schema")).count()
nb_incomplets = df_meteo_check.filter(F.col("is_incomplete_record")).count()
nb_rejets_meteo = df_meteo_rejets.count()

print("=== BILAN CONTRÔLES SILVER LOT 4 (MÉTÉO & GÉO) ===")
print(f"Départements Silver               : {nb_dept}")
print(f"Stations météo Silver             : {nb_stations}")
print(f"Relevés météo Silver              : {nb_meteo} (couples uniques poste/date : {nb_meteo_distinct})")
print(f"Rejets techniques météo           : {nb_rejets_meteo}")
print(f"Lignes janv-févr (sans INSOLH)    : {nb_jan_fev} (attendu : 708)")
print(f"Lignes incomplètes tracées (Q-09) : {nb_incomplets} (attendu : 121)")

assert nb_meteo == nb_meteo_distinct, "Erreur : doublons (num_poste, date_releve) présents dans silver.meteo !"
assert nb_jan_fev == 708, f"Erreur : {nb_jan_fev} lignes janv-févr au lieu de 708"
assert nb_incomplets == 121, f"Erreur : {nb_incomplets} lignes incomplètes au lieu de 121"

print("VALIDATION SILVER LOT 4 OK - Couche Silver complète et prête pour la couche Gold.")
