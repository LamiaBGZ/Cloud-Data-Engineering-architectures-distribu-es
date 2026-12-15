# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver — Lot 1 : Contrats & Historique SCD Type 2
# MAGIC **Propriétaire :** Arthur  
# MAGIC **Sources :** `workspace.bronze.contracts` (snapshot 01/01/2026), `workspace.bronze.cdc_contracts` (flux Debezium)  
# MAGIC **Cibles :**
# MAGIC - `workspace.silver.contrats_historique` (SCD Type 2, rejouable / idempotent)
# MAGIC - `workspace.silver.quarantine_contracts_cdc_doublons` (doublons CDC isolés)
# MAGIC - `workspace.silver.quarantine_contracts_rejets` (rejets éventuels)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DateType, TimestampType

# 1. Création du schéma cible Silver (sans toucher à Bronze)
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Lecture Bronze & Vérification des schémas

# COMMAND ----------

df_init_raw = spark.table("workspace.bronze.contracts")
df_cdc_raw = spark.table("workspace.bronze.cdc_contracts")

print(f"Lignes snapshot initial (contracts) : {df_init_raw.count()}")
print(f"Lignes flux CDC (cdc_contracts)     : {df_cdc_raw.count()}")

df_init_raw.printSchema()
df_cdc_raw.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Fonctions utilitaires (Décodage dates Debezium & normalisation)

# COMMAND ----------

def decode_debezium_date(col_expr):
    """
    Décode proprement une date issue de Debezium (qui peut être un entier = jours depuis 1970-01-01,
    un timestamp en millisecondes, ou une chaîne ISO YYYY-MM-DD).
    """
    col_str = col_expr.cast("string")
    return (
        F.when(col_expr.isNull() | (F.trim(col_str) == ""), F.lit(None).cast(DateType()))
        # Cas chaîne ISO YYYY-MM-DD
        .when(col_str.rlike(r"^\d{4}-\d{2}-\d{2}"), F.to_date(F.substring(col_str, 1, 10), "yyyy-MM-dd"))
        # Cas entier en jours depuis Epoch (ex: 20454 -> 2026-01-01)
        .when(col_str.rlike(r"^\d{1,6}$"), F.date_add(F.lit("1970-01-01").cast(DateType()), col_expr.cast("int")))
        # Cas timestamp en millisecondes
        .when(col_str.rlike(r"^\d{10,13}$"), F.to_date((col_expr.cast("long") / 1000).cast(TimestampType())))
        .otherwise(F.lit(None).cast(DateType()))
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Dédoublonnage du flux CDC et détection des inversions LSN

# COMMAND ----------

# Adaptation automatique selon que source.lsn est imbriqué (struct) ou aplati
cdc_cols = df_cdc_raw.columns
if "source" in cdc_cols:
    lsn_col = F.col("source.lsn").cast("long")
else:
    lsn_col = F.col("lsn").cast("long")

# Détection dynamique des colonnes de provenance disponibles dans cdc_contracts
src_file_col = F.col("source_file").cast("string") if "source_file" in cdc_cols else F.lit("bronze.cdc_contracts")
src_row_col = F.col("source_row").cast("long") if "source_row" in cdc_cols else F.monotonically_increasing_id()

# Extraction des champs métier depuis 'after' (pour 'c' et 'u') ou 'before' (pour 'd')
df_cdc_parsed = (
    df_cdc_raw
    .withColumn("lsn", lsn_col)
    .withColumn("op", F.lower(F.trim(F.col("op"))))
    .withColumn("event_ts_utc", (F.col("ts_ms").cast("long") / 1000).cast(TimestampType()))
    .withColumn("source_file", src_file_col)
    .withColumn("source_row", src_row_col)
    # Pour une suppression ('d'), les valeurs de la clé sont dans 'before'
    .withColumn("payload", F.when(F.col("op") == "d", F.col("before")).otherwise(F.col("after")))
    .withColumn("contract_id", F.col("payload.contract_id").cast("string"))
    .withColumn("customer_id", F.col("payload.customer_id").cast("string"))
    .withColumn("site_id", F.col("payload.site_id").cast("string"))
    .withColumn("tariff_option", F.upper(F.trim(F.col("payload.tariff_option").cast("string"))))
    .withColumn("subscribed_kva", F.col("payload.subscribed_kva").cast("double"))
    .withColumn("status", F.upper(F.trim(F.col("payload.status").cast("string"))))
    .withColumn("start_date", decode_debezium_date(F.col("payload.start_date")))
    .withColumn("end_date", decode_debezium_date(F.col("payload.end_date")))
)

# Clé naturelle d'unicité d'un événement CDC : (lsn, op, contract_id)
w_cdc_dedup = Window.partitionBy("lsn", "op", "contract_id").orderBy(
    F.col("event_ts_utc").asc_nulls_last(),
    F.col("source_file").asc(),
    F.col("source_row").asc()
)

df_cdc_ranked = df_cdc_parsed.withColumn("rn_cdc", F.row_number().over(w_cdc_dedup))

# Séparation : 157 événements valides distincts vs 5 doublons CDC
df_cdc_valid = df_cdc_ranked.filter(F.col("rn_cdc") == 1).drop("rn_cdc")
df_cdc_doublons = (
    df_cdc_ranked.filter(F.col("rn_cdc") > 1)
    .withColumn("quarantine_reason", F.lit("DOUBLON_CDC_LSN_OP_CONTRACT"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

# Comptage des inversions d'ordre LSN dans l'ordre d'arrivée des fichiers
w_file_order = Window.orderBy("source_file", "source_row")
df_inversions = (
    df_cdc_valid
    .withColumn("prev_lsn", F.lag("lsn").over(w_file_order))
    .filter(F.col("prev_lsn").isNotNull() & (F.col("lsn") < F.col("prev_lsn")))
)

print(f"Événements CDC distincts : {df_cdc_valid.count()} (attendu : 157)")
print(f"Doublons CDC isolés      : {df_cdc_doublons.count()} (attendu : 5)")
print(f"Inversions LSN corrigées : {df_inversions.count()} (attendu : 11)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Harmonisation Snapshot Initial (01/01/2026) + Flux CDC & SCD Type 2

# COMMAND ----------

# 4.1 Préparation du snapshot initial (443 contrats au 01/01/2026, LSN virtuel = 0)
df_init_clean = (
    df_init_raw
    .select(
        F.col("contract_id").cast("string").alias("contract_id"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.col("site_id").cast("string").alias("site_id"),
        F.upper(F.trim(F.col("tariff_option").cast("string"))).alias("tariff_option"),
        F.col("subscribed_kva").cast("double").alias("subscribed_kva"),
        F.upper(F.trim(F.col("status").cast("string"))).alias("status"),
        decode_debezium_date(F.col("start_date")).alias("start_date"),
        decode_debezium_date(F.col("end_date")).alias("end_date"),
        F.lit(0).cast("long").alias("lsn"),
        F.lit("snapshot").alias("cdc_op"),
        F.lit("2026-01-01 00:00:00").cast(TimestampType()).alias("change_ts_utc"),
        F.lit("bronze.contracts").alias("source_file"),
        F.lit(0).cast("long").alias("source_row")
    )
)

# 4.2 Préparation des 157 événements CDC ordonnés
df_cdc_events = (
    df_cdc_valid
    .select(
        "contract_id",
        "customer_id",
        "site_id",
        "tariff_option",
        "subscribed_kva",
        # Si suppression ('d'), on marque explicitement le statut supprimé tout en gardant les attributs
        F.when(F.col("op") == "d", F.lit("SUPPRIME")).otherwise(F.col("status")).alias("status"),
        "start_date",
        "end_date",
        "lsn",
        F.col("op").alias("cdc_op"),
        F.col("event_ts_utc").alias("change_ts_utc"),
        F.col("source_file").cast("string").alias("source_file"),
        F.col("source_row").cast("long").alias("source_row")
    )
)

# 4.3 Union chronologique stricte par (contract_id, lsn ASC)
df_timeline = df_init_clean.unionByName(df_cdc_events)

# Séparation des éventuels rejets (clé nulle ou start_date manquante)
df_rejets = (
    df_timeline
    .filter(F.col("contract_id").isNull() | (F.trim(F.col("contract_id")) == ""))
    .withColumn("quarantine_reason", F.lit("CONTRACT_ID_MANQUANT"))
    .withColumn("silver_processed_at", F.current_timestamp())
)

df_timeline_valid = df_timeline.filter(
    F.col("contract_id").isNotNull() & (F.trim(F.col("contract_id")) != "")
)

# 4.4 Calcul des bornes SCD Type 2 (valid_from / valid_to)
w_scd2 = Window.partitionBy("contract_id").orderBy(F.col("lsn").asc())

df_scd2 = (
    df_timeline_valid
    .withColumn("version_num", F.row_number().over(w_scd2))
    # Date de début de validité de la version :
    # - Pour la 1re version issue du snapshot (lsn=0), on prend start_date (ou 2026-01-01)
    # - Pour un événement CDC, on utilise la date d'effet métier ou la date du changement
    .withColumn(
        "valid_from",
        F.when(F.col("lsn") == 0, F.coalesce(F.col("start_date"), F.lit("2026-01-01").cast(DateType())))
        .when(F.col("version_num") == 1, F.coalesce(F.col("start_date"), F.to_date("change_ts_utc")))
        .otherwise(F.to_date("change_ts_utc"))
    )
    .withColumn("next_valid_from", F.lead("valid_from").over(w_scd2))
    .withColumn("next_lsn", F.lead("lsn").over(w_scd2))
    # Si une nouvelle version survient le même jour (même valid_from), on ferme à valid_from ;
    # sinon la version précédente est valide jusqu'à la veille de la suivante (bornes inclusives).
    .withColumn(
        "valid_to",
        F.when(
            F.col("next_lsn").isNotNull(),
            F.when(F.col("next_valid_from") > F.col("valid_from"), F.date_sub(F.col("next_valid_from"), 1))
            .otherwise(F.col("valid_from"))
        ).otherwise(F.col("end_date"))  # NULL si contrat toujours ouvert sans date de fin
    )
    .withColumn("is_current", F.col("next_lsn").isNull())
    .withColumn("is_deleted", F.col("cdc_op") == "d")
    .withColumn("silver_processed_at", F.current_timestamp())
    .drop("next_valid_from", "next_lsn")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Écriture idempotente des tables Silver & Quarantaine

# COMMAND ----------

(
    df_scd2.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.contrats_historique")
)

(
    df_cdc_doublons.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.quarantine_contracts_cdc_doublons")
)

(
    df_rejets.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.silver.quarantine_contracts_rejets")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Contrôles qualité bloquants (Validation Jalon S3)

# COMMAND ----------

df_check = spark.table("workspace.silver.contrats_historique")

nb_versions = df_check.count()
nb_cles_totales = df_check.select("contract_id").distinct().count()
nb_cles_actives_presentes = (
    df_check.filter((F.col("is_current") == True) & (F.col("is_deleted") == False))
    .select("contract_id")
    .distinct()
    .count()
)
nb_supprimes = df_check.filter(F.col("is_deleted") == True).select("contract_id").distinct().count()
nb_doublons_q = spark.table("workspace.silver.quarantine_contracts_cdc_doublons").count()

# Vérification d'absence de chevauchement strict d'intervalles pour un même contrat
w_check = Window.partitionBy("contract_id").orderBy(F.col("version_num").asc())
nb_chevauchements = (
    df_check
    .withColumn("prev_valid_to", F.lag("valid_to").over(w_check))
    .filter(
        F.col("prev_valid_to").isNotNull()
        & (F.col("valid_from") < F.col("prev_valid_to"))
    )
    .count()
)

# Vérification unicité de la version courante par contrat
nb_multi_current = (
    df_check.filter(F.col("is_current") == True)
    .groupBy("contract_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

print("=== BILAN CONTRÔLES SILVER CONTRATS ===")
print(f"Versions totales historisées        : {nb_versions}")
print(f"Clés totales (suppressions incl.)   : {nb_cles_totales}")
print(f"Clés encore présentes (non suppr.)  : {nb_cles_actives_presentes} (attendu : 502)")
print(f"Contrats supprimés (is_deleted)     : {nb_supprimes}")
print(f"Doublons CDC en quarantaine         : {nb_doublons_q} (attendu : 5)")
print(f"Chevauchements détectés             : {nb_chevauchements} (attendu : 0)")
print(f"Contrats avec >1 is_current         : {nb_multi_current} (attendu : 0)")

assert nb_cles_actives_presentes == 502, f"Erreur : {nb_cles_actives_presentes} clés présentes au lieu de 502"
assert nb_doublons_q == 5, f"Erreur : {nb_doublons_q} doublons CDC au lieu de 5"
assert nb_chevauchements == 0, f"Erreur : {nb_chevauchements} chevauchements d'intervalles détectés"
assert nb_multi_current == 0, f"Erreur : {nb_multi_current} contrats ont plusieurs versions courantes"

print("VALIDATION SILVER CONTRATS OK - Rejeu stable et SCD2 conforme.")
